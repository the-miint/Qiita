"""Isolated unit tests for `ingest_ena_reads.execute` — the download-and-store
step of the download-ena-study workflow.

Calls `execute()` directly (not through LocalBackend) so failures point at the
ingest loop, not framework wiring. The `_stage_run_reads` seam (metadata
resolution + HTTP download) and mint_sequence_range / get_sequence_range are
monkeypatched throughout, so this suite never touches live ENA or a real CP.
"""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import gzip
import json
import math
import os
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler
from pathlib import Path

import duckdb
import pytest
import yaml
from pydantic import ValidationError
from qiita_common.api_paths import (
    LOOPBACK_HOST,
    compute_read_source_path,
    compute_reads_staging_path,
)
from qiita_common.backend_failure import BackendFailure, FailureKind
from qiita_common.duckdb_miint import MIINT_ENA_PORTAL_URL_BASE_VAR
from qiita_common.insdc_accession import RUN_ACCESSION_FORM
from qiita_common.models import FailureType, WorkTicketFailureStage, WorkTicketState
from qiita_common.models.ena_import import (
    DEFAULT_DOWNLOAD_SOURCES,
    MAX_ENA_DOWNLOAD_RUN_CONCURRENCY,
    DownloadSource,
    IntegrityCheck,
    StoredRunOutcome,
)
from qiita_common.parquet import parquet_source
from qiita_common.testing.loopback import serve_on_loopback

import qiita_compute_orchestrator.jobs.ingest_ena_reads as ingest_module
import qiita_compute_orchestrator.sequence_range_retry as retry_module
from qiita_compute_orchestrator.jobs.ingest_ena_reads import Inputs, execute
from qiita_compute_orchestrator.miint import open_miint_conn
from qiita_compute_orchestrator.sequence_range import (
    MintedSequenceRange,
    SequenceRangeAlreadyExists,
)

_WORK_TICKET_IDX = 1
# The variable the live tests (`_LIVE`) are opted into with.
LIVE_OPT_IN = "QIITA_ENA_LIVE_SMOKE"


def _run(inputs: Inputs, workspace) -> dict:
    return asyncio.run(execute(inputs, workspace))


# Taken before `_portal_without_counts` replaces it, for a test that reads a stand-in
# served on its own.
_REAL_PORTAL_RUNS = ingest_module._portal_runs


@pytest.fixture(autouse=True)
def _portal_without_counts(request, monkeypatch):
    """The Portal reports no counts for a run, and layout SINGLE, unless a test says
    otherwise (`_Sources`), so a test about something else is not also a count check,
    and none reaches the network. The live tests (marked `_LIVE`) read the real Portal,
    a test using `portal_searches` reads its stand-in, and one calling
    `_REAL_PORTAL_RUNS` reads whatever `MIINT_ENA_PORTAL_URL_BASE` names."""
    live = any(
        LIVE_OPT_IN in str(mark.kwargs.get("reason", ""))
        for mark in request.node.iter_markers("skipif")
    )
    if not live and "portal_searches" not in request.fixturenames:
        monkeypatch.setattr(
            ingest_module,
            "_portal_runs",
            lambda run_accessions: {
                run: [ingest_module._PortalRun(None, None, "SINGLE", 0, 0)]
                for run in run_accessions
            },
        )


async def _no_range(*, http, prep_sample_idx):
    """A `get_sequence_range` fake: no range has been minted for any prep_sample."""
    return None


@pytest.fixture
def fake_mint(monkeypatch):
    """Replace mint_sequence_range with a recorder. Returns the list of
    (prep_sample_idx, count) calls; each mint starts at a per-prep_sample base so
    the written sequence_idx values are visible and distinct across runs."""
    calls: list[tuple[int, int]] = []

    async def _fake(*, http, prep_sample_idx, count, work_ticket_idx):
        calls.append((prep_sample_idx, count))
        base = 1000 * prep_sample_idx
        return MintedSequenceRange(
            prep_sample_idx=prep_sample_idx,
            sequence_idx_start=base,
            sequence_idx_stop=base + count - 1,
        )

    monkeypatch.setattr(retry_module, "mint_sequence_range", _fake)
    # No range before this step mints one, so a retry finds nothing to pin.
    monkeypatch.setattr(retry_module, "get_sequence_range", _no_range)
    return calls


def _write_intermediate(
    path,
    rows: list[tuple[int, str, str, list[int] | None, str | None, list[int] | None]],
) -> None:
    """Write the `_stage_run_reads` intermediate shape `(sequence_index, read_id,
    sequence1, qual1, sequence2, qual2)`. An empty `rows` writes a schema-correct
    0-row Parquet (a bare `VALUES` clause with no rows is not valid SQL)."""
    with duckdb.connect(":memory:") as conn:
        if not rows:
            conn.execute(
                "COPY (SELECT CAST(NULL AS BIGINT) AS sequence_index,"
                " CAST(NULL AS VARCHAR) AS read_id, CAST(NULL AS VARCHAR) AS sequence1,"
                " CAST(NULL AS UTINYINT[]) AS qual1, CAST(NULL AS VARCHAR) AS sequence2,"
                " CAST(NULL AS UTINYINT[]) AS qual2 WHERE false) "
                f"TO '{path}' (FORMAT PARQUET)"
            )
            return
        values = ", ".join(
            "(CAST(? AS BIGINT), CAST(? AS VARCHAR), CAST(? AS VARCHAR), "
            "CAST(? AS UTINYINT[]), CAST(? AS VARCHAR), CAST(? AS UTINYINT[]))"
            for _ in rows
        )
        params: list = []
        for sidx, rid, s1, q1, s2, q2 in rows:
            params.extend([sidx, rid, s1, q1, s2, q2])
        conn.execute(
            f"COPY (SELECT * FROM (VALUES {values}) "
            "AS t(sequence_index, read_id, sequence1, qual1, sequence2, qual2)) "
            f"TO '{path}' (FORMAT PARQUET)",
            params,
        )


def _write_ena_run_map(path, roster: list[tuple[int, str]]) -> None:
    """Write the `(prep_sample_idx, ena_run_accession)` roster Parquet the
    runner materializes for the step."""
    rows = ", ".join(f"({idx}, '{acc}')" for idx, acc in roster)
    with duckdb.connect(":memory:") as conn:
        conn.execute(
            "COPY (SELECT * FROM (VALUES " + rows + ") AS t(prep_sample_idx, ena_run_accession)) "
            f"TO '{path}' (FORMAT parquet)"
        )


def _durable_rows(staging_root, prep_sample_idx) -> list[tuple]:
    path = compute_reads_staging_path(staging_root, prep_sample_idx)
    with duckdb.connect(":memory:") as conn:
        return conn.execute(
            "SELECT prep_sample_idx, sequence_idx, sequence1 "
            f"FROM read_parquet('{parquet_source(path)}') ORDER BY sequence_idx"
        ).fetchall()


def _inputs(tmp_path, roster: list[tuple[int, str]], sources: str = "ena") -> Inputs:
    """The step's inputs for `roster`. ENA alone by default: the tests that patch only
    `_stage_run_reads` pin the ENA path, which `download_source=ena` takes and nothing
    else; the source-order tests pass `sources`."""
    ena_run_map = tmp_path / "ena_run_map.parquet"
    _write_ena_run_map(ena_run_map, roster)
    return Inputs(
        ena_run_map=ena_run_map,
        reads_staging_root=tmp_path / "staging",
        sequenced_pool_idx=5,
        sequencing_run_idx=3,
        work_ticket_idx=_WORK_TICKET_IDX,
        download_source=sources,
    )


def _fake_stage_run_reads_factory(by_run: dict[str, list[tuple]]):
    """Build a `_stage_run_reads`-shaped fake keyed by run_accession; each entry
    is the run's rows."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        rows = by_run[run_accession]
        _write_intermediate(intermediate_path, rows)
        return False

    return _fake


# ---------------------------------------------------------------------------
# Happy path
# ---------------------------------------------------------------------------


def test_ingests_every_run_once_paired_and_single(fake_mint, monkeypatch, tmp_path):
    """Two runs (paired- and single-end) each mint once at the exact read count
    and land in both the durable staging copy and the hardlinked register part."""
    fake = _fake_stage_run_reads_factory(
        {
            "ERR001": [
                (1, "r1", "ACGT", [40, 40, 40, 40], "TTTT", [40, 40, 40, 40]),
                (2, "r2", "GGGG", [40, 40, 40, 40], "CCCC", [40, 40, 40, 40]),
            ],
            "ERR002": [(1, "s1", "AAAA", [40, 40, 40, 40], None, None)],
        }
    )
    monkeypatch.setattr(ingest_module, "_stage_run_reads", fake)
    inputs = _inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])

    outputs = _run(inputs, tmp_path / "ws")

    assert sorted(fake_mint) == [(10, 2), (11, 1)]
    assert _durable_rows(inputs.reads_staging_root, 10) == [
        (10, 10000, "ACGT"),
        (10, 10001, "GGGG"),
    ]
    assert _durable_rows(inputs.reads_staging_root, 11) == [(11, 11000, "AAAA")]
    register_dir = outputs["read_staging_dir"] / "read"
    for idx in (10, 11):
        part = register_dir / f"{idx}_part_00000.parquet"
        durable = compute_reads_staging_path(inputs.reads_staging_root, idx)
        first = durable / "part_00000.parquet"
        assert part.exists() and part.stat().st_ino == first.stat().st_ino


def test_concurrent_pool_ingests_every_run_above_cap(fake_mint, monkeypatch, tmp_path):
    """A pool larger than the concurrency cap ingests every run: the bounded
    fan-out mints once per run and writes each durable copy + register part."""
    n = ingest_module._CONCURRENCY + 2
    by_run = {
        f"ERR{i:03d}": [(j + 1, f"r{i}_{j}", "ACGT", None, None, None) for j in range(i)]
        for i in range(1, n + 1)
    }
    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake_stage_run_reads_factory(by_run))
    inputs = _inputs(tmp_path, [(i, f"ERR{i:03d}") for i in range(1, n + 1)])

    outputs = _run(inputs, tmp_path / "ws")

    assert sorted(fake_mint) == [(i, i) for i in range(1, n + 1)]
    register_dir = outputs["read_staging_dir"] / "read"
    for i in range(1, n + 1):
        assert compute_reads_staging_path(inputs.reads_staging_root, i).exists()
        assert (register_dir / f"{i}_part_00000.parquet").exists()


@pytest.mark.parametrize("k", [1, 4, 8])
def test_run_concurrency_bounds_runs_in_flight(fake_mint, monkeypatch, tmp_path, k):
    """Runs in flight reach `run_concurrency`, limited by the default executor's workers."""
    n = 2 * k + 1
    lock = threading.Lock()
    state = {"now": 0, "peak": 0}

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        with lock:
            state["now"] += 1
            state["peak"] = max(state["peak"], state["now"])
        time.sleep(0.05)
        _write_intermediate(intermediate_path, [(1, "r", "ACGT", None, None, None)])
        with lock:
            state["now"] -= 1
        return False

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(i, f"ERR{i:03d}") for i in range(1, n + 1)])
    inputs = inputs.model_copy(update={"run_concurrency": k})

    _run(inputs, tmp_path / "ws")

    executor_workers = min(32, (os.process_cpu_count() or 1) + 4)
    assert state["peak"] == min(k, executor_workers)
    assert len(fake_mint) == n


def test_run_concurrency_defaults_to_four(tmp_path):
    assert _inputs(tmp_path, [(1, "ERR001")]).run_concurrency == ingest_module._CONCURRENCY == 4


@pytest.mark.parametrize("bad", [0, -1, MAX_ENA_DOWNLOAD_RUN_CONCURRENCY + 1])
def test_run_concurrency_out_of_range_is_rejected(tmp_path, bad):
    """0 would hang the semaphore; the cap is the documented bound."""
    with pytest.raises(ValidationError):
        Inputs(
            ena_run_map=tmp_path / "m.parquet",
            reads_staging_root=tmp_path / "staging",
            sequenced_pool_idx=5,
            sequencing_run_idx=3,
            work_ticket_idx=_WORK_TICKET_IDX,
            run_concurrency=bad,
        )


def test_per_slot_caps_follow_run_concurrency(fake_mint, monkeypatch, tmp_path, capsys):
    """The fixed allocation is split across `run_concurrency` slots, and the split
    reaches stderr (the SLURM job log)."""
    monkeypatch.setenv("SLURM_MEM_PER_NODE", str(56 * 1024))
    seen = []

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        seen.append((memory_gb, threads))
        _write_intermediate(intermediate_path, [(1, "r", "ACGT", None, None, None)])
        return False

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(1, "ERR001")]).model_copy(update={"run_concurrency": 8})

    _run(inputs, tmp_path / "ws")

    assert seen == [(4, 2)]
    assert (
        "ingest_ena_reads: 1 runs, run_concurrency=8 (4 GB, 2 threads per slot, 4 for an SRA read)"
        in capsys.readouterr().err
    )


def test_pre_sort_line_names_the_run_and_slot(fake_mint, monkeypatch, tmp_path, capsys):
    """The line before each sort names the run, its read count, the source they came
    from and its memory and thread budget, so a crash narrows to the runs whose sort
    had started."""
    monkeypatch.setenv("SLURM_MEM_PER_NODE", str(56 * 1024))

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        _write_intermediate(intermediate_path, [(1, "r", "ACGT", None, None, None)] * 3)
        return False

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(7, "ERR007")]).model_copy(update={"run_concurrency": 8})

    _run(inputs, tmp_path / "ws")

    assert (
        "ingest_ena_reads: sorting ERR007 (prep_sample 7): 3 reads from ENA (4 GB, 2 threads)"
        in capsys.readouterr().err
    )


def test_run_concurrency_bound_matches_workflow_schema():
    """The job's cap and the workflow's context_schema maximum cannot drift."""
    spec_path = Path(__file__).resolve().parents[2] / "workflows/download-ena-study/1.0.0.yaml"
    prop = yaml.safe_load(spec_path.read_text())["context_schema"]["properties"]["run_concurrency"]
    assert prop["maximum"] == MAX_ENA_DOWNLOAD_RUN_CONCURRENCY


# ---------------------------------------------------------------------------
# Idempotency
# ---------------------------------------------------------------------------


def test_rerun_skips_already_ingested(fake_mint, monkeypatch, tmp_path):
    """Idempotent: a second run whose durable copy exists does NOT re-fetch or
    re-mint, but still re-creates its register part (the workspace is fresh)."""
    calls: list[str] = []

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        calls.append(run_accession)
        _write_intermediate(intermediate_path, [(1, "r1", "ACGT", None, None, None)])
        return False

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001")])

    _run(inputs, tmp_path / "ws1")
    assert calls == ["ERR001"]
    assert fake_mint == [(10, 1)]

    outputs = _run(inputs, tmp_path / "ws2")
    # No second fetch or mint — the durable copy already exists.
    assert calls == ["ERR001"]
    assert fake_mint == [(10, 1)]
    assert (outputs["read_staging_dir"] / "read" / "10_part_00000.parquet").exists()


def test_stale_partial_does_not_count_as_ingested(fake_mint, monkeypatch, tmp_path):
    """A `.partial` left by a crashed prior attempt must NOT satisfy the
    idempotency skip — only the atomically-published durable read.parquet does."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        _write_intermediate(intermediate_path, [(1, "r1", "ACGT", None, None, None)])
        return False

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001")])
    durable = compute_reads_staging_path(inputs.reads_staging_root, 10)
    durable.parent.mkdir(parents=True)
    (durable.parent / f"{durable.name}.partial").write_text("truncated")

    _run(inputs, tmp_path / "ws")

    assert fake_mint == [(10, 1)]
    assert durable.exists()
    assert not (durable.parent / f"{durable.name}.partial").exists()


# ---------------------------------------------------------------------------
# Fail loud on zero reads
# ---------------------------------------------------------------------------


def test_zero_reads_is_permanent_bad_input(fake_mint, monkeypatch, tmp_path):
    """Unlike ingest_reads' empty-well case, an ENA run producing zero reads is
    anomalous, not a legitimate empty result — fail loud rather than silently
    register nothing."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        _write_intermediate(intermediate_path, [])
        return False

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.BAD_INPUT
    assert "zero reads" in exc.value.reason
    assert fake_mint == []


# ---------------------------------------------------------------------------
# Raised duckdb.Error classification
# ---------------------------------------------------------------------------


def test_transient_fetch_error_is_retriable(fake_mint, monkeypatch, tmp_path):
    """A raised duckdb.Error whose message is transport/network-shaped classifies
    EXTERNAL_FETCH_TRANSIENT (retriable)."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        raise duckdb.IOException(
            "read_ena_sequences: Connection timed out while resolving metadata"
        )

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.EXTERNAL_FETCH_TRANSIENT
    assert exc.value.transient is True
    assert "ERR001" in exc.value.reason


def test_format_fetch_error_is_permanent(fake_mint, monkeypatch, tmp_path):
    """A raised duckdb.Error that is NOT network-shaped (a format/parse failure)
    classifies BAD_INPUT (permanent) — retry would fail the same way."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        raise duckdb.IOException("read_ena_sequences: malformed FASTQ record in run 'ERR001'")

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.BAD_INPUT
    assert exc.value.transient is False


def test_md5_mismatch_fetch_error_is_retriable(fake_mint, monkeypatch, tmp_path):
    """miint cannot tell a transfer truncated on a member boundary from a digest
    that really disagrees, so an md5 mismatch is retried; the reason tells the
    operator how to check the digest if it keeps failing."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        raise duckdb.IOException(
            "read_ena_sequences: md5 mismatch for 'ERR001 ftp://...': ENA reported "
            "abc123 but downloaded bytes hash to def456"
        )

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.EXTERNAL_FETCH_TRANSIENT
    assert exc.value.transient is True
    assert "fastq_md5" in exc.value.reason.lower()
    assert "ena portal api" in exc.value.reason.lower()
    assert "retried" not in exc.value.reason


@pytest.mark.parametrize("prefix", ["duckdb_seq_read", "aspera_seq_read"])
def test_truncated_gzip_fetch_error_is_retriable(prefix, fake_mint, monkeypatch, tmp_path):
    """A gzip that ends before its end marker classifies retriable, with a reason
    naming the run."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        raise duckdb.IOException(
            f"{prefix}: gzip stream truncated before end marker (download likely incomplete)"
        )

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.EXTERNAL_FETCH_TRANSIENT
    assert exc.value.transient is True
    assert "ERR001" in exc.value.reason
    assert "end marker" in exc.value.reason


def test_gzip_decompression_error_classifies_bad_input():
    """Damaged gzip data fails the same way each time. `_run` re-raises an error
    `_is_permanent_fetch_error` does not name, so the classifier is called directly."""
    exc = duckdb.IOException("duckdb_seq_read: gzip decompression error")

    failure = ingest_module._classify_ena_fetch_error("ERR001", exc, step_name="ingest_ena_reads")
    assert failure.kind == FailureKind.BAD_INPUT


def test_md5_error_with_transient_marker_still_classifies_transient(
    fake_mint, monkeypatch, tmp_path
):
    """Ordering regression: the transient-marker check runs BEFORE the md5
    branch, so an error mentioning both still classifies
    EXTERNAL_FETCH_TRANSIENT."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        raise duckdb.IOException(
            "read_ena_sequences: md5 verification aborted: connection reset by peer"
        )

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.EXTERNAL_FETCH_TRANSIENT
    assert exc.value.transient is True
    assert "fastq_md5" not in exc.value.reason.lower()


def _http_error(status: int, message: str) -> duckdb.HTTPException:
    """A duckdb.HTTPException as httpfs and miint's ENA client raise it: with the
    response's status in `status_code`, which a constructed one lacks."""
    error = duckdb.HTTPException(message)
    error.status_code = status
    return error


@pytest.mark.parametrize(
    "error",
    [
        # ENA's metadata API, after miint's own retries
        _http_error(
            500,
            "HTTP Error: ENA request failed with HTTP 500 (URL: "
            "https://www.ebi.ac.uk/ena/portal/api/search?result=read_run)",
        ),
        _http_error(
            429,
            "HTTP Error: ENA request failed with HTTP 429 (URL: "
            "https://www.ebi.ac.uk/ena/portal/api/search?result=read_run)",
        ),
        # the file server, through httpfs, when a run's file is opened
        _http_error(
            503,
            "HTTP Error: Request returned HTTP 503 for HTTP HEAD to "
            "'https://ftp.sra.ebi.ac.uk/vol1/fastq/ERR001/ERR001.fastq.gz'",
        ),
        _http_error(
            408,
            "HTTP Error: Request returned HTTP 408 for HTTP HEAD to "
            "'https://ftp.sra.ebi.ac.uk/vol1/fastq/ERR001/ERR001.fastq.gz'",
        ),
        # no usable HTTP status
        _http_error(
            0,
            "HTTP Error: HTTP GET error on "
            "'https://ftp.sra.ebi.ac.uk/vol1/fastq/ERR001/ERR001.fastq.gz' (HTTP 0)",
        ),
        duckdb.IOException(
            "IO Error: Could not connect to server error for HTTP HEAD to "
            "'https://ftp.sra.ebi.ac.uk/vol1/fastq/ERR001/ERR001.fastq.gz'"
        ),
        # ENA's "Not all results may have been written" answer, which miint
        # quotes from duckdb-miint#310 on, after its own retries
        duckdb.IOException(
            "IO Error: ENA request failed after 4 attempts: the last response was "
            'incomplete, ENA wrote "ERROR occurred. Not all results may have been '
            'written." in place of the search results (URL: '
            "https://www.ebi.ac.uk/ena/portal/api/search)"
        ),
    ],
)
def test_unavailable_server_fetch_error_is_retriable(fake_mint, monkeypatch, tmp_path, error):
    """ENA or its file server answering with a failure a later attempt can clear
    is retried, and reported as a transient fetch error."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        raise error

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.EXTERNAL_FETCH_TRANSIENT
    assert exc.value.transient is True
    assert ingest_module.TRANSIENT_FETCH_ERROR_TEXT in exc.value.reason


@pytest.mark.parametrize(
    "first_error",
    [
        "unexpected end of stream",
        # a network word in the transfer's own error must not make the run read
        # as ENA being unreachable
        "connection reset by peer",
    ],
)
def test_mid_stream_fetch_error_is_retried_as_partial_data(
    fake_mint, monkeypatch, tmp_path, first_error
):
    """A run that broke mid-download is retried, and its reason says the data is
    partial, not that ENA could not be reached."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        raise duckdb.IOException(
            "IO Error: read_ena_sequences: every run failed (1): ERR001; "
            f"first error: {first_error}"
        )

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.EXTERNAL_FETCH_TRANSIENT
    assert exc.value.transient is True
    assert ingest_module.TRANSIENT_FETCH_ERROR_TEXT not in exc.value.reason
    assert ingest_module._PARTIAL_RUN_TEXT in exc.value.reason
    assert ingest_module._MID_STREAM_RERUN_HINT in exc.value.reason


def test_not_found_fetch_error_is_permanent(fake_mint, monkeypatch, tmp_path):
    """A run whose file is missing is missing on every attempt, so a raised 404
    fails the ticket at once instead of using up its retries."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        raise _http_error(
            404,
            "HTTP Error: HTTP GET error on "
            "'https://ftp.sra.ebi.ac.uk/vol1/fastq/ERR001/ERR001.fastq.gz' "
            "(HTTP 404 Not Found)",
        )

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.BAD_INPUT
    assert exc.value.transient is False


# ---------------------------------------------------------------------------
# Several failed runs in one pool
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("permanent_first", [True, False])
def test_transient_failure_wins_over_permanent_in_any_roster_order(
    fake_mint, monkeypatch, tmp_path, permanent_first
):
    """A transient run decides the kind, so the ticket retries first whatever
    the roster order. The reason still names every failed run."""
    bad = "ERR001" if permanent_first else "ERR002"

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        if run_accession == bad:
            raise duckdb.InvalidInputException("read_ena_sequences: malformed FASTQ record")
        raise duckdb.IOException("read_ena_sequences: md5 mismatch for run: expected a got b")

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.EXTERNAL_FETCH_TRANSIENT
    assert exc.value.transient is True
    assert "ERR001" in exc.value.reason
    assert "ERR002" in exc.value.reason


def test_transient_failures_name_every_failed_run(fake_mint, monkeypatch, tmp_path):
    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        raise duckdb.IOException("read_ena_sequences: md5 mismatch for run: expected a got b")

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.EXTERNAL_FETCH_TRANSIENT
    assert "ERR001" in exc.value.reason
    assert "ERR002" in exc.value.reason


def test_many_failed_runs_cap_the_combined_reason(fake_mint, monkeypatch, tmp_path):
    """Dozens of failed runs must not produce a reason with one entry per run."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        raise duckdb.IOException("read_ena_sequences: md5 mismatch for run: expected a got b")

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    accessions = [f"ERR{i:03d}" for i in range(1, 41)]
    inputs = _inputs(tmp_path, [(i, acc) for i, acc in enumerate(accessions, start=10)])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    reason = exc.value.reason
    assert reason.startswith("40 runs failed: ")
    assert "ERR001" in reason and "ERR003" in reason
    assert "and 37 more failed runs: " in reason
    assert "ERR004" in reason and "ERR023" in reason
    assert "ERR024" not in reason and "ERR040" not in reason
    assert reason.endswith(", ERR023, …")


def test_deciding_transient_run_keeps_its_full_reason_in_a_capped_reason(
    fake_mint, monkeypatch, tmp_path
):
    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        if run_accession == "ERR009":
            raise duckdb.IOException("read_ena_sequences: md5 mismatch for run: expected a got b")
        raise duckdb.InvalidInputException("read_ena_sequences: malformed FASTQ record")

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    accessions = [f"ERR{i:03d}" for i in range(1, 11)]
    inputs = _inputs(tmp_path, [(i, acc) for i, acc in enumerate(accessions, start=10)])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.EXTERNAL_FETCH_TRANSIENT
    assert "ENA run ERR009: downloaded bytes don't match" in exc.value.reason
    assert "md5 mismatch" in exc.value.reason


def test_every_run_failed_permanently_raises_permanent(fake_mint, monkeypatch, tmp_path):
    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        raise duckdb.InvalidInputException("read_ena_sequences: malformed FASTQ record")

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.BAD_INPUT
    assert not (tmp_path / "ws" / ingest_module.RUN_OUTCOMES_FILENAME).exists()


# ---------------------------------------------------------------------------
# A pool with some permanently failed runs lands the rest
# ---------------------------------------------------------------------------

_GOOD_ROWS = [(1, "r1", "ACGT", None, None, None)]


def _failed_run_outcomes(outputs) -> list[dict]:
    """The failed runs `run_outcomes` lists; the stored ones carry no failure."""
    return [o for o in json.loads(outputs["run_outcomes"].read_text()) if "failure_reason" in o]


def _fake_with_failing_run(bad_run: str, failure):
    """A `_stage_run_reads` fake where `bad_run` fails as `failure` (a raised
    exception, or a count) and every other run is good."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        if run_accession != bad_run:
            _write_intermediate(intermediate_path, _GOOD_ROWS)
            return False
        if isinstance(failure, BaseException):
            raise failure
        _write_intermediate(intermediate_path, [])
        return failure

    return _fake


@pytest.mark.parametrize(
    "failure",
    [
        duckdb.IOException("read_ena_sequences: malformed FASTQ record in run 'ERR001'"),
        duckdb.IOException(
            "IO Error: read_ena_sequences: no sequence data found for the provided accession(s)"
        ),
        _http_error(
            404, "HTTP Error: HTTP GET error on 'https://ftp.example/x.fastq.gz' (HTTP 404)"
        ),
        0,
    ],
    ids=["format-error", "no-sequence-data", "http-404", "zero-reads"],
)
def test_permanently_failed_run_does_not_block_the_good_runs(
    fake_mint, monkeypatch, tmp_path, failure
):
    """The good run is minted, stored and registered; the permanent one is only
    listed in `run_outcomes`, with no mint and no register part."""
    monkeypatch.setattr(
        ingest_module, "_stage_run_reads", _fake_with_failing_run("ERR001", failure)
    )
    inputs = _inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])

    outputs = _run(inputs, tmp_path / "ws")

    assert fake_mint == [(11, 1)]
    register_dir = outputs["read_staging_dir"] / "read"
    assert [p.name for p in register_dir.iterdir()] == ["11_part_00000.parquet"]
    (failed,) = _failed_run_outcomes(outputs)
    assert failed["prep_sample_idx"] == 10
    assert failed["ena_run_accession"] == "ERR001"
    assert failed["failure_type"] == FailureType.PERMANENT.value
    assert "ERR001" in failed["failure_reason"]


@pytest.mark.parametrize(
    "failure",
    [
        duckdb.OutOfMemoryException(
            "Out of Memory Error: failed to allocate data of size 16.0 MiB (1.0 GiB/1.0 GiB used)"
        ),
        duckdb.IOException("IO Error: No space left on device writing the intermediate Parquet"),
        _http_error(403, "HTTP Error: HTTP GET error on 'https://ftp.example/x' (HTTP 403)"),
    ],
    ids=["oom", "local-io", "http-403"],
)
def test_unrecognized_error_fails_the_step_beside_a_good_run(
    fake_mint, monkeypatch, tmp_path, failure
):
    """The raw error propagates, not a BackendFailure, so a Slurm OOM traceback is
    still upgraded to OOM_KILLED."""
    monkeypatch.setattr(
        ingest_module, "_stage_run_reads", _fake_with_failing_run("ERR001", failure)
    )
    inputs = _inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])

    with pytest.raises(type(failure)) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value is failure
    assert not (tmp_path / "ws" / ingest_module.RUN_OUTCOMES_FILENAME).exists()


def test_transient_failure_wins_over_an_unrecognized_error(fake_mint, monkeypatch, tmp_path):
    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        if run_accession == "ERR001":
            raise duckdb.OutOfMemoryException("Out of Memory Error: failed to allocate data")
        if run_accession == "ERR002":
            raise duckdb.IOException("read_ena_sequences: md5 mismatch for run: expected a got b")
        _write_intermediate(intermediate_path, _GOOD_ROWS)
        return False

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001"), (11, "ERR002"), (12, "ERR003")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.EXTERNAL_FETCH_TRANSIENT


def test_run_outcomes_is_a_top_level_json_file(fake_mint, monkeypatch, tmp_path):
    """register-files would load a top-level `.parquet` as its own table, so the
    outcome list must not be one."""
    monkeypatch.setattr(
        ingest_module,
        "_stage_run_reads",
        _fake_with_failing_run("ERR001", duckdb.IOException("malformed FASTQ record")),
    )
    inputs = _inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])

    outputs = _run(inputs, tmp_path / "ws")

    assert (
        outputs["run_outcomes"] == outputs["read_staging_dir"] / ingest_module.RUN_OUTCOMES_FILENAME
    )
    assert not list(outputs["read_staging_dir"].glob("*.parquet"))


def test_run_outcomes_lists_every_stored_run_with_its_source(fake_mint, monkeypatch, tmp_path):
    """With every run stored, `run_outcomes` names no failure, only where each run came
    from and the check it passed."""
    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake_with_failing_run("none", 0))
    inputs = _inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])

    outputs = _run(inputs, tmp_path / "ws")

    assert sorted(json.loads(outputs["run_outcomes"].read_text()), key=str) == [
        {
            "prep_sample_idx": psi,
            "ena_run_accession": acc,
            "reads_source": "ena",
            "download_integrity_check": "fastq_md5",
        }
        for psi, acc in [(10, "ERR001"), (11, "ERR002")]
    ]


def test_transient_failure_beside_a_stored_run_retries_the_step(fake_mint, monkeypatch, tmp_path):
    """A stored run does not let a transient failure land: the step fails so the
    ticket retries, and no outcome file is written."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        if run_accession == "ERR001":
            raise duckdb.IOException("read_ena_sequences: md5 mismatch for run: expected a got b")
        _write_intermediate(intermediate_path, _GOOD_ROWS)
        return False

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.transient is True
    assert not (tmp_path / "ws" / ingest_module.RUN_OUTCOMES_FILENAME).exists()


def test_transient_and_permanent_failures_beside_a_stored_run_retry_first(
    fake_mint, monkeypatch, tmp_path
):
    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        if run_accession == "ERR001":
            raise duckdb.InvalidInputException("read_ena_sequences: malformed FASTQ record")
        if run_accession == "ERR002":
            raise duckdb.IOException("read_ena_sequences: md5 mismatch for run: expected a got b")
        _write_intermediate(intermediate_path, _GOOD_ROWS)
        return False

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001"), (11, "ERR002"), (12, "ERR003")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.EXTERNAL_FETCH_TRANSIENT


_MD5_MISMATCH = "read_ena_sequences: md5 mismatch for run: expected a got b"
_MALFORMED = "read_ena_sequences: malformed FASTQ record"


def _final_inputs(tmp_path, roster) -> Inputs:
    return Inputs(**{**_inputs(tmp_path, roster).model_dump(), "final_attempt": True})


def test_final_attempt_lands_the_stored_run_and_records_the_transient_failure(
    fake_mint, monkeypatch, tmp_path
):
    monkeypatch.setattr(
        ingest_module,
        "_stage_run_reads",
        _fake_with_failing_run("ERR001", duckdb.IOException(_MD5_MISMATCH)),
    )
    inputs = _final_inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])

    outputs = _run(inputs, tmp_path / "ws")

    assert fake_mint == [(11, 1)]
    assert [p.name for p in (outputs["read_staging_dir"] / "read").iterdir()] == [
        "11_part_00000.parquet"
    ]
    (failed,) = _failed_run_outcomes(outputs)
    assert failed["ena_run_accession"] == "ERR001"
    assert failed["failure_type"] == FailureType.RETRIABLE.value


def test_final_attempt_gives_each_failure_its_own_type(fake_mint, monkeypatch, tmp_path):
    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        if run_accession == "ERR001":
            raise duckdb.InvalidInputException(_MALFORMED)
        if run_accession == "ERR002":
            raise duckdb.IOException(_MD5_MISMATCH)
        _write_intermediate(intermediate_path, _GOOD_ROWS)
        return False

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _final_inputs(tmp_path, [(10, "ERR001"), (11, "ERR002"), (12, "ERR003")])

    outputs = _run(inputs, tmp_path / "ws")

    types = {o["ena_run_accession"]: o["failure_type"] for o in _failed_run_outcomes(outputs)}
    assert types == {
        "ERR001": FailureType.PERMANENT.value,
        "ERR002": FailureType.RETRIABLE.value,
    }


def test_final_attempt_still_raises_when_no_run_was_stored(fake_mint, monkeypatch, tmp_path):
    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        raise duckdb.IOException(_MD5_MISMATCH)

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _final_inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.transient is True


def test_final_attempt_still_fails_the_step_on_an_unrecognized_error(
    fake_mint, monkeypatch, tmp_path
):
    monkeypatch.setattr(
        ingest_module,
        "_stage_run_reads",
        _fake_with_failing_run("ERR001", duckdb.OutOfMemoryException("Out of Memory Error")),
    )
    inputs = _final_inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])

    with pytest.raises(duckdb.OutOfMemoryException):
        _run(inputs, tmp_path / "ws")


def test_final_attempt_counts_an_earlier_attempts_stored_run_as_stored(
    fake_mint, monkeypatch, tmp_path
):
    """The only run that fetches fails, but a prior attempt stored the other one (as
    one file, the shape a copy had before reads were stored as parts)."""
    inputs = _final_inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])
    durable = compute_reads_staging_path(inputs.reads_staging_root, 11)
    durable.parent.mkdir(parents=True)
    _write_intermediate(durable, [(1, "r1", "ACGT", None, None, None)])
    monkeypatch.setattr(
        ingest_module,
        "_stage_run_reads",
        _fake_with_failing_run("ERR001", duckdb.IOException(_MD5_MISMATCH)),
    )

    outputs = _run(inputs, tmp_path / "ws")

    assert [p.name for p in (outputs["read_staging_dir"] / "read").iterdir()] == ["11.parquet"]
    (failed,) = _failed_run_outcomes(outputs)
    assert failed["ena_run_accession"] == "ERR001"


def test_final_attempt_defaults_to_false_and_parses_the_runners_string(tmp_path):
    assert _inputs(tmp_path, [(10, "ERR001")]).final_attempt is False
    base = _inputs(tmp_path, [(10, "ERR001")]).model_dump()
    assert Inputs(**{**base, "final_attempt": "True"}).final_attempt is True
    assert Inputs(**{**base, "final_attempt": "False"}).final_attempt is False


def test_permanent_mint_failure_fails_the_step_beside_a_good_run(monkeypatch, tmp_path):
    """Only fetch failures are landable. A permanent failure in the mint is a
    fault in the ticket, not a bad run, so it fails the whole step."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        _write_intermediate(intermediate_path, _GOOD_ROWS)
        return False

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)

    async def _mint(http, prep_sample_idx, count, *, work_ticket_idx, step_name):
        if prep_sample_idx == 10:
            raise BackendFailure(
                kind=FailureKind.UNKNOWN_PERMANENT,
                stage=WorkTicketFailureStage.STEP_RUN,
                step_name=step_name,
                reason="mint refused",
            )
        return 1

    monkeypatch.setattr(ingest_module, "mint_or_reuse_sequence_range", _mint)
    monkeypatch.setattr(retry_module, "get_sequence_range", _no_range)
    inputs = _inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])

    with pytest.raises(BackendFailure, match="mint refused"):
        _run(inputs, tmp_path / "ws")
    assert not (tmp_path / "ws" / ingest_module.RUN_OUTCOMES_FILENAME).exists()


# ---------------------------------------------------------------------------
# Range reuse — wiring only (see test_ingest_reads.py for the full matrix)
# ---------------------------------------------------------------------------


def test_reuses_existing_range_on_mint_conflict(monkeypatch, tmp_path):
    """Durable absent + mint 409s ⇒ read the existing range back and reuse its
    start, proving `mint_or_reuse_sequence_range` is wired into this job."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        _write_intermediate(
            intermediate_path,
            [
                (1, "r1", "ACGT", None, None, None),
                (2, "r2", "TTTT", None, None, None),
            ],
        )
        return False

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)

    async def _conflict(*, http, prep_sample_idx, count, work_ticket_idx):
        raise SequenceRangeAlreadyExists(prep_sample_idx, count)

    monkeypatch.setattr(retry_module, "mint_sequence_range", _conflict)

    async def _existing(*, http, prep_sample_idx):
        return MintedSequenceRange(
            prep_sample_idx=prep_sample_idx,
            sequence_idx_start=5000,
            sequence_idx_stop=5001,
            minted_by_work_ticket_idx=_WORK_TICKET_IDX,
            minted_by_work_ticket_state="processing",
        )

    monkeypatch.setattr(retry_module, "get_sequence_range", _existing)
    inputs = _inputs(tmp_path, [(10, "ERR001")])

    _run(inputs, tmp_path / "ws")

    assert _durable_rows(inputs.reads_staging_root, 10) == [
        (10, 5000, "ACGT"),
        (10, 5001, "TTTT"),
    ]


# ---------------------------------------------------------------------------
# Empty / unreadable roster
# ---------------------------------------------------------------------------


@pytest.fixture
def no_download(monkeypatch):
    """Fail the test if any run is fetched."""

    def _fake(*args):
        raise AssertionError("nothing may be downloaded")

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)


@pytest.mark.parametrize(
    "accession",
    ["ERX000001", "SAMEA1234", "PRJEB1", "not-an-accession", " ERR001", "ERR001\n"],
)
def test_a_roster_accession_that_is_not_exactly_a_run_is_refused_before_any_download(
    fake_mint, no_download, tmp_path, accession
):
    """Another kind, a malformed value and a padded run accession are each refused,
    named by prep_sample, before any run is fetched."""
    inputs = _inputs(tmp_path, [(10, "ERR001"), (11, accession)])

    with pytest.raises(ValueError) as raised:
        _run(inputs, tmp_path / "ws")

    message = str(raised.value)
    assert message.startswith("1 sequenced_sample(s) of this pool carry an ena_run_accession ")
    assert f"({RUN_ACCESSION_FORM}, with no surrounding whitespace)" in message
    assert message.endswith(f"every run under it. Refused: prep_sample 11: {accession!r}")
    assert fake_mint == []


@pytest.mark.parametrize("extra", [0, 1])
def test_capped_join_marks_only_a_list_past_the_cap(extra):
    listed = ingest_module._REASON_LISTED_ITEMS
    items = [f"i{n}" for n in range(listed + extra)]

    joined = ingest_module._capped_join(items)

    assert joined == ", ".join(items[:listed]) + (", …" if extra else "")


def test_the_refusal_lists_the_first_prep_samples_and_marks_the_rest(
    fake_mint, no_download, tmp_path
):
    listed = ingest_module._REASON_LISTED_ITEMS
    inputs = _inputs(tmp_path, [(psi, f"ERX{psi:06d}") for psi in range(listed + 1)])

    with pytest.raises(ValueError) as raised:
        _run(inputs, tmp_path / "ws")

    message = str(raised.value)
    assert message.startswith(f"{listed + 1} sequenced_sample(s) ")
    assert f"prep_sample {listed - 1}: " in message
    assert f"prep_sample {listed}: " not in message
    assert message.endswith(f"prep_sample {listed - 1}: 'ERX{listed - 1:06d}', …")
    assert fake_mint == []


def test_empty_run_map_raises_value_error(tmp_path):
    """An empty ena_run_map.parquet is a resolver/dispatch bug, not a legitimate
    empty ticket — ValueError -> BAD_INPUT via the framework dispatcher."""
    ena_run_map = tmp_path / "ena_run_map.parquet"
    with duckdb.connect(":memory:") as conn:
        conn.execute(
            "COPY (SELECT * FROM (VALUES (1, 'x')) "
            "AS t(prep_sample_idx, ena_run_accession) WHERE false) "
            f"TO '{ena_run_map}' (FORMAT parquet)"
        )
    inputs = Inputs(
        ena_run_map=ena_run_map,
        reads_staging_root=tmp_path / "staging",
        sequenced_pool_idx=5,
        sequencing_run_idx=3,
        work_ticket_idx=_WORK_TICKET_IDX,
    )
    with pytest.raises(ValueError, match="ena_run_map is empty"):
        _run(inputs, tmp_path / "ws")


@pytest.mark.skipif(
    os.environ.get("QIITA_ENA_LIVE_SMOKE") != "1",
    reason="hits live ENA + real miint; opt in with QIITA_ENA_LIVE_SMOKE=1",
)
def test_ingests_a_real_public_ena_run_live_smoke(fake_mint, tmp_path):
    """Live smoke: a real, small public ENA run downloads end-to-end through the
    UNMOCKED `_stage_run_reads` seam (real miint + real network). Opt-in via
    `QIITA_ENA_LIVE_SMOKE=1` because this component's Makefile runs bare `pytest`
    with no `-m` deselection, so an unconditional `@pytest.mark.system` would NOT
    be excluded by `make test`.

    Accession DRR037815: SINGLE-layout ILLUMINA, fastq_bytes=1774 (~1.7 KB
    gzipped, about as small as a real public Illumina run gets), public since
    2016. DDBJ-submitted (DRR prefix), but ENA mirrors and serves it exactly like
    a native ERR/SRR run."""
    inputs = _inputs(tmp_path, [(10, "DRR037815")])
    outputs = _run(inputs, tmp_path / "ws")
    assert fake_mint and fake_mint[0][0] == 10
    assert (outputs["read_staging_dir"] / "read" / "10_part_00000.parquet").exists()


# ---------------------------------------------------------------------------
# Source order: NCBI SRA first, ENA as the fallback
# ---------------------------------------------------------------------------


def _counts(rows) -> tuple[int, int, int]:
    """`(spots, paired, bases)` of intermediate rows, as `_stage_run_reads_sra` returns."""
    paired = sum(1 for r in rows if r[4] is not None)
    return len(rows), paired, sum(len(r[2]) + len(r[4] or "") for r in rows)


class _Sources:
    """Fakes for the fetch seams, recording which source each run was asked of.

    `sra` / `ena` map a run to its outcome there: rows, or an exception to raise. A
    run missing from a map fails that source's test loudly (it was not expected to be
    asked). `portal` maps a run to the Portal's `(read_count, base_count,
    library_layout[, fastq_files[, unchecked_fastqs]])`, or None (no record), with every
    file miint reads checked against an md5 unless it says otherwise; a run it leaves out
    gets counts that agree with its SRA rows, or its ENA rows when SRA has none, and
    layout SINGLE.
    `portal_error`, when given, is what reading the Portal raises. `md5_skipped` names the
    runs whose ENA read skipped an md5 check."""

    def __init__(self, *, sra=None, ena=None, portal=None, portal_error=None, md5_skipped=()):
        self.sra, self.ena, self.portal = sra or {}, ena or {}, portal or {}
        self.portal_error = portal_error
        self.md5_skipped = set(md5_skipped)
        self.calls: list[tuple[str, str]] = []
        self.portal_calls: list[list[str]] = []

    def _answer(self, source, by_run, run_accession, intermediate_path):
        self.calls.append((source, run_accession))
        outcome = by_run[run_accession]
        if isinstance(outcome, BaseException):
            raise outcome
        _write_intermediate(intermediate_path, outcome)
        return outcome

    def portal_runs(self, run_accessions):
        self.portal_calls.append(list(run_accessions))
        if self.portal_error is not None:
            raise self.portal_error
        records = {}
        for run in run_accessions:
            if run in self.portal:
                answer = self.portal[run]
                if answer is not None:
                    # A tuple that leaves out `fastq_files` lists no FASTQs.
                    answer = (*answer, *(0,) * (5 - len(answer)))
                    records[run] = [ingest_module._PortalRun(*answer)]
                continue
            rows = next(
                (r for r in (self.sra.get(run), self.ena.get(run)) if isinstance(r, list)),
                [],
            )
            spots, _, bases = _counts(rows)
            records[run] = [ingest_module._PortalRun(spots, bases, "SINGLE", 0, 0)]
        return records

    def stage_sra(self, run_accession, intermediate_path, duckdb_tmp, memory_gb, threads):
        return _counts(self._answer("sra", self.sra, run_accession, intermediate_path))

    def stage_ena(
        self, run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads
    ):
        self._answer("ena", self.ena, run_accession, intermediate_path)
        return run_accession in self.md5_skipped

    def install(self, monkeypatch):
        monkeypatch.setattr(ingest_module, "_portal_runs", self.portal_runs)
        monkeypatch.setattr(ingest_module, "_stage_run_reads_sra", self.stage_sra)
        monkeypatch.setattr(ingest_module, "_stage_run_reads", self.stage_ena)
        return self


def _outcomes_by_run(outputs) -> dict[str, dict]:
    return {o["ena_run_accession"]: o for o in json.loads(outputs["run_outcomes"].read_text())}


# A 503 that outlasted httpfs's retries, as `read_ncbi_sra_sequences` reports it: an
# HTTPException with the status in `status_code`.
_SRA_503_TEXT = (
    "HTTP Error: read_ncbi_sra_sequences: SRR001: HTTP GET error on "
    "'https://sra-pub-run-odp.s3.amazonaws.com/sra/SRR001/SRR001' (HTTP 503 Service Unavailable)"
)
_SRA_503 = _http_error(503, _SRA_503_TEXT)
_SRA_ROWS = [(1, "SRR001.1", "ACGT", [30] * 4, "TTTT", [30] * 4)]
# The same run from ENA: the same counts as SRA's copy, other bases so a test can tell
# which source was stored.
_ENA_ROWS = [(1, "SRR001.1", "GGGG", [40] * 4, "CCCC", [40] * 4)]


def test_download_source_defaults_to_sra_then_ena(tmp_path):
    """The default a ticket gets when it names no source: SRA's copy first."""
    inputs = Inputs(
        ena_run_map=tmp_path / "m.parquet",
        reads_staging_root=tmp_path / "staging",
        sequenced_pool_idx=5,
        sequencing_run_idx=3,
        work_ticket_idx=_WORK_TICKET_IDX,
    )
    assert inputs.download_source == (DownloadSource.SRA, DownloadSource.ENA)


@pytest.mark.parametrize(
    ("given", "parsed"),
    [
        ("ena", (DownloadSource.ENA,)),
        ("sra", (DownloadSource.SRA,)),
        ("ena,sra", (DownloadSource.ENA, DownloadSource.SRA)),
        (["sra", "ena"], (DownloadSource.SRA, DownloadSource.ENA)),
    ],
)
def test_download_source_parses_the_runners_string_and_a_list(tmp_path, given, parsed):
    """The runner hands a `params:` value over as a string, so the order arrives
    comma-joined; a direct caller may pass a list."""
    base = _inputs(tmp_path, [(10, "SRR001")]).model_dump()
    assert Inputs(**{**base, "download_source": given}).download_source == parsed


@pytest.mark.parametrize("bad", ["", "sra,sra", "ncbi", "sra,,ena", []])
def test_download_source_refuses_an_empty_repeated_or_unknown_source(tmp_path, bad):
    base = _inputs(tmp_path, [(10, "SRR001")]).model_dump()
    with pytest.raises(ValidationError):
        Inputs(**{**base, "download_source": bad})


def test_a_run_on_sra_is_stored_from_sra_and_ena_is_not_asked(fake_mint, monkeypatch, tmp_path):
    fakes = _Sources(sra={"SRR001": _SRA_ROWS}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")

    outputs = _run(inputs, tmp_path / "ws")

    assert fakes.calls == [("sra", "SRR001")]
    assert _durable_rows(inputs.reads_staging_root, 10) == [(10, 10000, "ACGT")]
    assert _outcomes_by_run(outputs)["SRR001"] == {
        "prep_sample_idx": 10,
        "ena_run_accession": "SRR001",
        "reads_source": "sra",
        "download_integrity_check": "portal_counts",
    }


def test_an_sra_read_gets_four_threads_and_the_sort_fits_the_step_cpu(
    fake_mint, monkeypatch, tmp_path
):
    """The SRA read gets at least the 4 DuckDB threads that miint's SRA reader needs
    (duckdb-miint#567; the measurement is on `_SRA_DUCKDB_THREADS`). The sort is
    CPU-bound, so every slot sorting at once must still fit the step's `cpu:`, and the
    slot's memory must leave headroom for every slot reading SRA at once."""
    monkeypatch.setenv("SLURM_MEM_PER_NODE", str(56 * 1024))
    fakes = _Sources(sra={"SRR001": _SRA_ROWS}).install(monkeypatch)
    sra_caps, sort_threads = [], []

    def _stage_sra(run_accession, intermediate_path, duckdb_tmp, memory_gb, threads):
        sra_caps.append((memory_gb, threads))
        return fakes.stage_sra(run_accession, intermediate_path, duckdb_tmp, memory_gb, threads)

    def _sort(*args, **kwargs):
        sort_threads.append(args[-1])
        return real_sort(*args, **kwargs)

    real_sort = ingest_module.write_read_parts
    monkeypatch.setattr(ingest_module, "_stage_run_reads_sra", _stage_sra)
    monkeypatch.setattr(ingest_module, "write_read_parts", _sort)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra")
    spec_path = Path(__file__).resolve().parents[2] / "workflows/download-ena-study/1.0.0.yaml"
    step_cpu = yaml.safe_load(spec_path.read_text())["steps"][0]["baseline_resources"]["cpu"]

    _run(inputs, tmp_path / "ws")

    [(memory_gb, sra_threads)] = sra_caps
    assert sra_threads >= 4, "at 2 threads miint's SRA reader re-fetches blocks"
    [sort] = sort_threads
    assert inputs.run_concurrency * sort <= step_cpu
    # Headroom written out (2 GB base, 0.5 GB per thread) rather than taken from
    # `duckdb_headroom_gb`, so that a smaller headroom there fails here.
    headroom = 2 + math.ceil(0.5 * inputs.run_concurrency * sra_threads)
    assert inputs.run_concurrency * memory_gb + headroom <= 56


@pytest.mark.parametrize(
    "sra_failure",
    [
        duckdb.IOException(
            "IO Error: read_ncbi_sra_sequences: SRR001: HTTP HEAD error on "
            "'https://sra-pub-run-odp.s3.amazonaws.com/sra/SRR001/SRR001' (HTTP 404 Not Found)"
        ),
        duckdb.InvalidInputException(
            "Invalid Input Error: read_ncbi_sra_sequences: SRR001: "
            "SRA Lite: original qualities removed"
        ),
        duckdb.InvalidInputException("Invalid Input Error: read_ncbi_sra_sequences: SRR001: cSRA"),
        duckdb.IOException("IO Error: read_ncbi_sra_sequences: SRR001: blob checksum mismatch"),
        _SRA_503,
        "count-mismatch",
        "zero-rows",
    ],
    ids=[
        "no-object",
        "sra-lite",
        "csra",
        "damaged",
        "transient",
        "count-mismatch",
        "zero-rows",
    ],
)
def test_a_run_sra_cannot_supply_is_stored_from_ena(fake_mint, monkeypatch, tmp_path, sra_failure):
    """No object, a refused kind (cSRA, SRA Lite), damage, a transient error that
    outlasted httpfs's retries, counts that disagree with the Portal, or no reads: the
    run is fetched from ENA instead, and recorded as ENA's."""
    portal = {}
    if sra_failure == "count-mismatch":
        extra_spot = (2, "SRR001.2", "AAAA", [30] * 4, "AAAA", [30] * 4)
        sra_failure, portal = (
            [*_SRA_ROWS, extra_spot],
            {"SRR001": (*_counts(_ENA_ROWS)[::2], "SINGLE")},
        )
    sra = {"SRR001": [] if sra_failure == "zero-rows" else sra_failure}
    fakes = _Sources(sra=sra, ena={"SRR001": _ENA_ROWS}, portal=portal).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")

    outputs = _run(inputs, tmp_path / "ws")

    assert fakes.calls == [("sra", "SRR001"), ("ena", "SRR001")]
    assert _durable_rows(inputs.reads_staging_root, 10) == [(10, 10000, "GGGG")]
    assert _outcomes_by_run(outputs)["SRR001"]["reads_source"] == "ena"
    assert _outcomes_by_run(outputs)["SRR001"]["download_integrity_check"] == "fastq_md5"
    assert fake_mint == [(10, 1)]


def test_a_run_the_portal_has_no_record_of_is_read_from_no_source(fake_mint, monkeypatch, tmp_path):
    """The run was registered from the Portal, and both sources are checked against it:
    SRA's copy by its counts, ENA's files found through it. With no record, neither copy
    can be checked, so neither is read (SRA's object would otherwise be fetched whole
    first), and the run fails naming the missing record."""
    fakes = _Sources(
        sra={"SRR001": _SRA_ROWS}, ena={"SRR001": _ENA_ROWS}, portal={"SRR001": None}
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")

    assert fakes.portal_calls == [["SRR001"]]
    assert fakes.calls == []
    assert exc.value.kind is FailureKind.BAD_INPUT
    assert "SRA run SRR001" in exc.value.reason and "ENA run SRR001" in exc.value.reason
    assert "no record" in exc.value.reason


def test_a_run_the_portal_has_no_record_of_names_it_when_no_source_supplies_it(
    fake_mint, monkeypatch, tmp_path
):
    _Sources(sra={"SRR001": _SRA_ROWS}, portal={"SRR001": None}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra")

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind is FailureKind.BAD_INPUT
    assert "SRR001" in exc.value.reason and "no record" in exc.value.reason


def test_each_run_falls_back_on_its_own(fake_mint, monkeypatch, tmp_path):
    """The fallback is per run: one run SRA lacks comes from ENA, its sibling still
    from SRA, and each outcome names its own source."""
    fakes = _Sources(
        sra={
            "SRR001": _SRA_ROWS,
            "SRR002": duckdb.IOException("read_ncbi_sra_sequences: SRR002: (HTTP 404 Not Found)"),
        },
        ena={"SRR002": _ENA_ROWS},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001"), (11, "SRR002")], sources="sra,ena")

    outputs = _run(inputs, tmp_path / "ws")

    assert sorted(fakes.calls) == [("ena", "SRR002"), ("sra", "SRR001"), ("sra", "SRR002")]
    sources = {acc: o["reads_source"] for acc, o in _outcomes_by_run(outputs).items()}
    assert sources == {"SRR001": "sra", "SRR002": "ena"}


def test_a_run_no_source_can_supply_fails_naming_both(fake_mint, monkeypatch, tmp_path):
    """A run neither archive serves (no SRA object, no FASTQ at ENA) fails permanently,
    and its reason says what each source answered, so the operator need not re-derive
    which one was asked."""
    _Sources(
        sra={
            "SRR001": duckdb.IOException("read_ncbi_sra_sequences: SRR001: (HTTP 404 Not Found)"),
            "SRR002": _SRA_ROWS,
        },
        ena={"SRR001": duckdb.IOException("read_ena_sequences: no sequence data found")},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001"), (11, "SRR002")], sources="sra,ena")

    outputs = _run(inputs, tmp_path / "ws")

    (failed,) = _failed_run_outcomes(outputs)
    assert failed["ena_run_accession"] == "SRR001"
    assert failed["failure_type"] == FailureType.PERMANENT.value
    reason = failed["failure_reason"]
    assert "SRA run SRR001" in reason and "404" in reason
    assert "ENA run SRR001" in reason and "no sequence data" in reason


def test_a_transient_sra_failure_keeps_a_run_retriable_when_ena_lacks_it(
    fake_mint, monkeypatch, tmp_path
):
    """ENA's permanent answer does not make the run permanent while SRA's failure was
    one a retry can clear: the ticket retries, since SRA may serve it next time."""
    _Sources(
        sra={"SRR001": _SRA_503},
        ena={"SRR001": duckdb.IOException("read_ena_sequences: no sequence data found")},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.transient is True
    assert "SRA run SRR001" in exc.value.reason and "ENA run SRR001" in exc.value.reason


def test_an_sra_status_only_in_the_error_text_is_not_read(fake_mint, monkeypatch, tmp_path):
    """Retriability comes from `status_code`, which every staged build (duckdb-miint
    `9acdaee` on) sets; a status that appears only in the message is not parsed, so
    upstream rewording an error cannot change how a run is classified."""
    _Sources(
        sra={"SRR001": duckdb.IOException(_SRA_503_TEXT)},
        ena={"SRR001": duckdb.IOException("read_ena_sequences: no sequence data found")},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.transient is False
    assert exc.value.kind is FailureKind.BAD_INPUT


@pytest.mark.parametrize(
    "error",
    [
        duckdb.OutOfMemoryException("Out of Memory Error: failed to allocate data"),
        duckdb.IOException("IO Error: No space left on device writing the intermediate"),
        duckdb.InvalidInputException("Invalid Input Error: COPY option not recognised"),
    ],
    ids=["oom", "local-disk", "own-sql"],
)
def test_an_unrecognised_sra_error_fails_the_step_without_asking_ena(
    fake_mint, monkeypatch, tmp_path, error
):
    """Out of memory, a full disk or the job's own SQL is the job's fault, not SRA's:
    none names the run as `read_ncbi_sra_sequences`'s errors do, so it propagates as
    is, and the runner retries with more memory or an operator sees it, rather than
    the run falling back to ENA or being recorded as a bad run."""
    fakes = _Sources(sra={"SRR001": error}, portal={"SRR001": (1, 8, "SINGLE")}).install(
        monkeypatch
    )
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")

    with pytest.raises(type(error)) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value is error
    assert fakes.calls == [("sra", "SRR001")]


def test_a_portal_outage_fails_the_run_without_falling_back(fake_mint, monkeypatch, tmp_path):
    """The Portal's counts are read before SRA's object. Failing to read them is the
    Portal's failure, not SRA's: the run is not fetched from ENA, which finds its
    FASTQs through the same Portal, and the ticket retries."""
    outage = _http_error(503, "HTTP Error: ENA request failed with HTTP 503 (URL: portal)")
    fakes = _Sources(sra={"SRR001": _SRA_ROWS}, portal_error=outage).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.transient is True
    assert exc.value.reason.startswith("ENA run SRR001")
    assert fakes.calls == []


def test_a_portal_outage_on_the_final_attempt_lands_an_earlier_attempts_run(
    fake_mint, monkeypatch, tmp_path
):
    """A failed Portal read is the failure of each run that it searched, not of the step:
    a run that an earlier attempt stored lands, and the run that needed the counts is
    recorded retriable, so a re-import fetches it again."""
    outage = _http_error(503, "HTTP Error: ENA request failed with HTTP 503 (URL: portal)")
    fakes = _Sources(ena={"ERR001": _ENA_ROWS}, portal_error=outage).install(monkeypatch)
    inputs = _final_inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])
    durable = compute_reads_staging_path(inputs.reads_staging_root, 11)
    durable.parent.mkdir(parents=True)
    _write_intermediate(durable, [(1, "r1", "ACGT", None, None, None)])

    outputs = _run(inputs, tmp_path / "ws")

    assert fakes.calls == []
    assert fakes.portal_calls == [["ERR001"]]
    assert [p.name for p in (outputs["read_staging_dir"] / "read").iterdir()] == ["11.parquet"]
    (failed,) = _failed_run_outcomes(outputs)
    assert failed["ena_run_accession"] == "ERR001"
    assert failed["failure_type"] == FailureType.RETRIABLE.value


def test_a_retry_with_every_run_stored_reads_no_portal_counts(fake_mint, monkeypatch, tmp_path):
    """The counts are only for runs still to fetch: when an earlier attempt stored every
    run, the Portal is not searched, so a Portal error of any kind cannot fail a retry
    that has nothing left to download, nor lose the stored runs on the final attempt."""
    error = duckdb.BinderException("Binder Error: no such column")
    fakes = _Sources(portal_error=error).install(monkeypatch)
    inputs = _final_inputs(tmp_path, [(10, "ERR001"), (11, "ERR002")])
    for psi in (10, 11):
        durable = compute_reads_staging_path(inputs.reads_staging_root, psi)
        durable.parent.mkdir(parents=True)
        _write_intermediate(durable, [(1, "r1", "ACGT", None, None, None)])

    outputs = _run(inputs, tmp_path / "ws")

    assert fakes.portal_calls == []
    assert sorted(p.name for p in (outputs["read_staging_dir"] / "read").iterdir()) == [
        "10.parquet",
        "11.parquet",
    ]
    assert _failed_run_outcomes(outputs) == []


def test_an_unrecognized_portal_error_fails_the_step(fake_mint, monkeypatch, tmp_path):
    """An error that is neither ENA being unavailable nor a bad run is the job's own: the
    step fails with it, before any run is fetched."""
    error = duckdb.BinderException("Binder Error: no such column")
    fakes = _Sources(ena={"ERR001": _ENA_ROWS}, portal_error=error).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "ERR001")])

    with pytest.raises(duckdb.BinderException):
        _run(inputs, tmp_path / "ws")
    assert fakes.calls == []


def _portal_search_body(path: str, rows_for) -> bytes:
    """A Portal stand-in's answer to miint's `read_run` search at `path`: the TSV header
    of the fields it asks for, then the rows `rows_for(accession)` gives for each
    accession its query names (each row the fields' values; none for an accession the
    stand-in has no record of)."""
    import re
    from urllib.parse import parse_qs, urlparse

    qs = parse_qs(urlparse(path).query)
    names = qs["fields"][0].split(",")
    lines = ["\t".join(names)]
    for accession in re.findall(r'"([^"]+)"', qs["query"][0]):
        for row in rows_for(accession):
            lines.append("\t".join(str(row.get(name, "")) for name in names))
    return ("\n".join(lines) + "\n").encode()


@pytest.fixture
def portal_searches(monkeypatch):
    """A Portal API stand-in for `MIINT_ENA_PORTAL_URL_BASE` that answers miint's
    `read_run` searches for the runs it knows. Yields `(counts, extra_rows, searches)`:
    the test fills `counts` (a run to its `(read_count, base_count)`, or to
    `(read_count, base_count, library_layout, fastq_ftp)`) and, for an answer
    the Portal should not give, `extra_rows` (a searched run to further rows, shaped as
    `counts`' values with the run accession first, answered after its own), and
    `searches` records each search's query as the stand-in received it. A
    `(..., fastq_ftp, fastq_md5)` value also gives the run's `fastq_md5`."""
    from http.server import BaseHTTPRequestHandler
    from urllib.parse import parse_qs, urlparse

    from qiita_common.testing.loopback import serve_on_loopback

    counts: dict[str, tuple] = {}
    extra_rows: dict[str, list[tuple]] = {}
    searches: list[str] = []

    def _rows(run):
        rows = [(run, *counts[run])] if run in counts else []
        names = (
            "run_accession",
            "read_count",
            "base_count",
            "library_layout",
            "fastq_ftp",
            "fastq_md5",
        )
        # A row that leaves out its layout is SINGLE, as most runs are.
        return [
            {"library_layout": "SINGLE", **dict(zip(names, row))}
            for row in [*rows, *extra_rows.get(run, [])]
        ]

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            searches.append(parse_qs(urlparse(self.path).query)["query"][0])
            body = _portal_search_body(self.path, _rows)
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    with serve_on_loopback(_Handler) as port:
        url = f"http://{LOOPBACK_HOST}:{port}/portal/api"
        monkeypatch.setenv(MIINT_ENA_PORTAL_URL_BASE_VAR, url)
        yield counts, extra_rows, searches


def test_the_rosters_portal_counts_are_read_together(
    fake_mint, portal_searches, monkeypatch, tmp_path
):
    """The roster's counts are read together, not in one search per run
    (`execute` says why), and each run is still checked against its own: the
    run whose counts disagree is refused, the run the Portal has no record of is refused
    (by ENA, the only source asked under the stand-in), and their siblings are
    stored."""
    counts, _, searches = portal_searches
    counts.update({"SRR001": (1, 8), "SRR002": (1, 8), "SRR003": (2, 12)})
    by_run = {run: _ENA_ROWS for run in [*counts, "SRR004"]}
    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake_stage_run_reads_factory(by_run))
    # The run with no record sits mid-roster, so counts assigned by position rather than
    # by accession would hand its neighbors' counts down the roster.
    roster = [(10, "SRR001"), (11, "SRR004"), (12, "SRR002"), (13, "SRR003")]
    inputs = _inputs(tmp_path, roster)

    outputs = _run(inputs, tmp_path / "ws")

    assert len(searches) == 1, searches
    assert sorted(fake_mint) == [(10, 1), (12, 1)]
    reasons = {o["ena_run_accession"]: o["failure_reason"] for o in _failed_run_outcomes(outputs)}
    assert reasons.keys() == {"SRR003", "SRR004"}
    assert "read_count 2 and base_count 12" in reasons["SRR003"]
    assert "no record" in reasons["SRR004"]


def test_a_portal_answer_naming_a_run_not_searched_for_retries_the_ticket(
    fake_mint, portal_searches, monkeypatch, tmp_path
):
    """miint refuses a batched answer holding a row whose run was not searched for, and the
    step retries every run searched (`_ENA_UNREQUESTED_RUN_MARKER` says why)."""
    counts, extra_rows, _ = portal_searches
    counts.update({"SRR001": (1, 8), "SRR002": (1, 8)})
    extra_rows["SRR002"] = [("SRR999", 1, 8)]
    by_run = {"SRR001": _ENA_ROWS, "SRR002": _ENA_ROWS}
    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake_stage_run_reads_factory(by_run))
    inputs = _inputs(tmp_path, [(10, "SRR001"), (11, "SRR002")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.transient is True
    assert "matches no requested run" in exc.value.reason
    assert fake_mint == []


def test_the_portal_read_carries_each_runs_layout_and_fastq_counts(portal_searches):
    """The one read of the roster's records gives `_stores_pairs_only` its layout, and
    `_is_uncompared_ena_copy` and its refusal the FASTQ count and the files miint reads
    unchecked (`_unchecked_fastqs`), per run."""
    counts, _, _ = portal_searches
    counts.update(
        {
            "SRR001": (
                3,
                18,
                "PAIRED",
                "h/SRR001.fastq.gz;h/SRR001_1.fastq.gz;h/SRR001_2.fastq.gz",
                "a" * 32 + ";" + "b" * 32,
            ),
            "SRR002": (2, 6, "SINGLE", "h/SRR002.fastq.gz"),
        }
    )

    assert ingest_module._portal_runs(["SRR001", "SRR002", "SRR003"]) == {
        "SRR001": [ingest_module._PortalRun(3, 18, "PAIRED", 3, 2)],
        "SRR002": [ingest_module._PortalRun(2, 6, "SINGLE", 1, 1)],
    }


_RUN_1_2 = ("h/SRR001.fastq.gz", "h/SRR001_1.fastq.gz", "h/SRR001_2.fastq.gz")
_XYZ = ("h/x.fastq.gz", "h/y.fastq.gz", "h/z.fastq.gz")
_MD5_A, _MD5_B, _MD5_C = "a" * 32, "b" * 32, "c" * 32


@pytest.mark.parametrize(
    ("layout", "fastq_ftp", "fastq_md5", "unchecked"),
    [
        ("PAIRED", _RUN_1_2, (_MD5_A, _MD5_B, _MD5_C), 0),
        # The Portal lists the third FASTQ first; its digest is not one miint checks.
        ("PAIRED", _RUN_1_2, ("", _MD5_B, _MD5_C), 0),
        ("PAIRED", (*_RUN_1_2[1:], _RUN_1_2[0]), (_MD5_B, _MD5_C, ""), 0),
        ("PAIRED", _RUN_1_2, (_MD5_A, "", _MD5_C), 1),
        ("PAIRED", _RUN_1_2, ("", "", ""), 2),
        # A trailing empty entry is past the `_1`/`_2` positions, so both are checked.
        ("PAIRED", _RUN_1_2, (_MD5_A, _MD5_B, _MD5_C, ""), 0),
        # `_2`'s position has no entry: the digests left are not one per file read.
        ("PAIRED", _RUN_1_2, (_MD5_A, _MD5_B), 2),
        # Not exactly two `_1`/`_2` files: miint reads the first two.
        ("PAIRED", _XYZ, (_MD5_A, _MD5_B, ""), 0),
        ("PAIRED", _XYZ, ("", _MD5_B, _MD5_C), 1),
        ("PAIRED", _XYZ, (_MD5_B, _MD5_C), 2),
        # A SINGLE run is not filtered, and miint reads its first file only.
        ("SINGLE", _RUN_1_2, (_MD5_A, "", _MD5_C), 0),
        ("SINGLE", _RUN_1_2, ("", _MD5_B, _MD5_C), 1),
        ("SINGLE", ("h/SRR001.fastq.gz",), (), 1),
    ],
)
def test_unchecked_fastqs_follows_miints_choice_of_files_and_digests(
    layout, fastq_ftp, fastq_md5, unchecked
):
    assert ingest_module._unchecked_fastqs(layout, list(fastq_ftp), list(fastq_md5)) == unchecked


def test_a_run_whose_portal_rows_disagree_is_refused(
    fake_mint, portal_searches, monkeypatch, tmp_path
):
    """A run with Portal rows whose counts differ is refused even though one row agrees
    with its reads (`_portal_rows_disagree` says why); identical rows are one answer, so
    that run is stored."""
    counts, extra_rows, _ = portal_searches
    counts.update({"SRR001": (2, 12), "SRR002": (1, 8)})
    extra_rows.update({"SRR001": [("SRR001", 1, 8)], "SRR002": [("SRR002", 1, 8)]})
    by_run = {"SRR001": _ENA_ROWS, "SRR002": _ENA_ROWS}
    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake_stage_run_reads_factory(by_run))
    inputs = _inputs(tmp_path, [(10, "SRR001"), (11, "SRR002")])

    outputs = _run(inputs, tmp_path / "ws")

    assert fake_mint == [(11, 1)]
    (failed,) = _failed_run_outcomes(outputs)
    assert failed["ena_run_accession"] == "SRR001"
    assert failed["failure_type"] == FailureType.PERMANENT.value
    assert "read_count 2 and base_count 12" in failed["failure_reason"]
    assert "read_count 1 and base_count 8" in failed["failure_reason"]


@pytest.mark.parametrize(
    ("row", "extra", "stated"),
    [
        (
            ("PAIRED", "h/SRR001_1.fastq.gz;h/SRR001_2.fastq.gz"),
            ("SINGLE", "h/SRR001_1.fastq.gz;h/SRR001_2.fastq.gz"),
            ("library_layout PAIRED, 2 FASTQs", "library_layout SINGLE, 2 FASTQs"),
        ),
        (
            ("PAIRED", "h/SRR001_1.fastq.gz;h/SRR001_2.fastq.gz"),
            ("PAIRED", "h/SRR001.fastq.gz;h/SRR001_1.fastq.gz;h/SRR001_2.fastq.gz"),
            ("library_layout PAIRED, 2 FASTQs", "library_layout PAIRED, 3 FASTQs"),
        ),
        (
            ("PAIRED", "h/SRR001_1.fastq.gz;h/SRR001_2.fastq.gz", "a" * 32 + ";" + "b" * 32),
            ("PAIRED", "h/SRR001_1.fastq.gz;h/SRR001_2.fastq.gz", "a" * 32),
            (
                "2 FASTQs, no fastq_md5 digest for 0 of the files miint reads",
                "2 FASTQs, no fastq_md5 digest for 2 of the files miint reads",
            ),
        ),
        (
            ("PAIRED", "h/SRR001_1.fastq.gz;h/SRR001_2.fastq.gz", "a" * 32 + ";" + "b" * 32),
            ("PAIRED", "h/SRR001_1.fastq.gz;h/SRR001_2.fastq.gz", "a" * 32 + ";"),
            (
                "2 FASTQs, no fastq_md5 digest for 0 of the files miint reads",
                "2 FASTQs, no fastq_md5 digest for 1 of the files miint reads",
            ),
        ),
    ],
    ids=["layout-only", "fastq-count-only", "md5-missing", "md5-empty"],
)
def test_portal_rows_that_differ_in_one_field_are_refused(
    fake_mint, portal_searches, monkeypatch, tmp_path, row, extra, stated
):
    """Rows that agree on counts but differ in `library_layout` alone, in FASTQ count
    alone, or in how many files miint reads unchecked alone, are refused: which reads the run keeps
    (`_stores_pairs_only`), or whether ENA's copy is refused before it is read
    (`_is_uncompared_ena_copy`), would follow the row order."""
    counts, extra_rows, _ = portal_searches
    counts["SRR001"] = (2, 12, *row)
    extra_rows["SRR001"] = [("SRR001", 2, 12, *extra)]
    monkeypatch.setattr(
        ingest_module, "_stage_run_reads", _fake_stage_run_reads_factory({"SRR001": _ENA_ROWS})
    )

    with pytest.raises(BackendFailure) as exc:
        _run(_inputs(tmp_path, [(10, "SRR001")]), tmp_path / "ws")

    assert fake_mint == []
    assert exc.value.kind == FailureKind.BAD_INPUT
    assert all(s in exc.value.reason for s in stated)


def test_ena_first_asks_sra_only_for_a_run_ena_lacks(fake_mint, monkeypatch, tmp_path):
    fakes = _Sources(
        sra={"SRR002": _SRA_ROWS},
        ena={"SRR001": _ENA_ROWS, "SRR002": duckdb.IOException("no sequence data found")},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001"), (11, "SRR002")], sources="ena,sra")

    outputs = _run(inputs, tmp_path / "ws")

    assert sorted(fakes.calls) == [("ena", "SRR001"), ("ena", "SRR002"), ("sra", "SRR002")]
    sources = {acc: o["reads_source"] for acc, o in _outcomes_by_run(outputs).items()}
    assert sources == {"SRR001": "ena", "SRR002": "sra"}


def test_ena_alone_never_asks_sra(fake_mint, monkeypatch, tmp_path):
    """`download_source=ena`: one ENA fetch per run, SRA never asked, and a failure is
    ENA's own, worded as ENA's."""
    fakes = _Sources(
        ena={
            "SRR001": duckdb.IOException("read_ena_sequences: no sequence data found"),
            "SRR002": _ENA_ROWS,
        },
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001"), (11, "SRR002")], sources="ena")

    outputs = _run(inputs, tmp_path / "ws")

    assert sorted(fakes.calls) == [("ena", "SRR001"), ("ena", "SRR002")]
    (failed,) = _failed_run_outcomes(outputs)
    assert failed["failure_reason"].startswith("ENA run SRR001: fetch failed")
    assert "SRA" not in failed["failure_reason"]


def test_the_ena_portal_override_skips_sra(fake_mint, monkeypatch, tmp_path):
    """`MIINT_ENA_PORTAL_URL_BASE` points miint's ENA reads at a stand-in whose local
    copy is meant to win, so SRA is not asked even when the order names it first."""
    monkeypatch.setenv(MIINT_ENA_PORTAL_URL_BASE_VAR, f"http://{LOOPBACK_HOST}:9/portal/api")
    fakes = _Sources(ena={"SRR001": _ENA_ROWS}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")

    outputs = _run(inputs, tmp_path / "ws")

    assert fakes.calls == [("ena", "SRR001")]
    assert _outcomes_by_run(outputs)["SRR001"]["reads_source"] == "ena"


def test_sra_alone_under_the_portal_override_is_refused_before_any_download(
    fake_mint, monkeypatch, tmp_path
):
    monkeypatch.setenv(MIINT_ENA_PORTAL_URL_BASE_VAR, f"http://{LOOPBACK_HOST}:9/portal/api")
    fakes = _Sources().install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra")

    with pytest.raises(ValueError, match=MIINT_ENA_PORTAL_URL_BASE_VAR):
        _run(inputs, tmp_path / "ws")
    assert fakes.calls == []


def test_a_rerun_reports_the_source_an_earlier_attempt_stored_from(
    fake_mint, monkeypatch, tmp_path
):
    """A ticket retry skips a run already stored, and still lists where its reads came
    from: the source is kept beside the durable copy, not only in the attempt's memory."""
    fakes = _Sources(sra={"SRR001": _SRA_ROWS}, portal={"SRR001": (0, 0, "SINGLE")})
    fakes.install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")
    _run(inputs, tmp_path / "ws1")

    outputs = _run(inputs, tmp_path / "ws2")

    assert fakes.calls == [("sra", "SRR001")]
    assert _outcomes_by_run(outputs)["SRR001"]["reads_source"] == "sra"
    assert _outcomes_by_run(outputs)["SRR001"]["download_integrity_check"] == "sra_checksums"


def test_a_run_stored_before_sources_were_recorded_lists_no_source(
    fake_mint, monkeypatch, tmp_path
):
    """A durable copy with nothing beside it was stored before this step recorded
    sources: it registers, and `run_outcomes` claims no source for it."""
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")
    durable = compute_reads_staging_path(inputs.reads_staging_root, 10)
    durable.parent.mkdir(parents=True)
    _write_intermediate(durable, _GOOD_ROWS)
    fakes = _Sources().install(monkeypatch)

    outputs = _run(inputs, tmp_path / "ws")

    assert fakes.calls == []
    # One file: the shape a copy had before reads were stored as parts.
    assert (outputs["read_staging_dir"] / "read" / "10.parquet").exists()
    assert json.loads(outputs["run_outcomes"].read_text()) == []


@pytest.fixture
def cp_ranges(monkeypatch):
    """The control plane's range table: a prep_sample's first mint records its range,
    and a later mint 409s and reads it back, minted by the asking ticket and still in
    flight, as a ticket retry finds it."""
    ranges: dict[int, MintedSequenceRange] = {}

    async def _mint(*, http, prep_sample_idx, count, work_ticket_idx):
        if prep_sample_idx in ranges:
            raise SequenceRangeAlreadyExists(prep_sample_idx, count)
        base = 1000 * prep_sample_idx
        ranges[prep_sample_idx] = MintedSequenceRange(
            prep_sample_idx=prep_sample_idx,
            sequence_idx_start=base,
            sequence_idx_stop=base + count - 1,
            minted_by_work_ticket_idx=work_ticket_idx,
            minted_by_work_ticket_state="processing",
        )
        return ranges[prep_sample_idx]

    async def _existing(*, http, prep_sample_idx):
        return ranges.get(prep_sample_idx)

    monkeypatch.setattr(retry_module, "mint_sequence_range", _mint)
    monkeypatch.setattr(retry_module, "get_sequence_range", _existing)
    return ranges


def _killed_after_the_mint(monkeypatch):
    """Make the next sort die (OOM, walltime): the range is minted, the durable copy is
    never published."""
    real = ingest_module.write_read_parts
    calls = {"n": 0}

    def _write(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise MemoryError("killed after the mint")
        return real(*args, **kwargs)

    monkeypatch.setattr(ingest_module, "write_read_parts", _write)


# Two copies of one run with different read counts. With the Portal reporting no counts
# for the run (`(None, None)`), no count check refuses either copy, so only the pin keeps
# a retry on the copy the numbering was minted from.
_SRA_TWO_PAIRS = [
    (1, "SRR001.1", "ACGT", [30] * 4, "TTTT", [30] * 4),
    (2, "SRR001.2", "CCCC", [30] * 4, "GGGG", [30] * 4),
]
_ENA_ONE_PAIR = [(1, "SRR001.1", "ACGT", [30] * 4, "TTTT", [30] * 4)]
_ENA_503 = _http_error(503, "HTTP Error: GET of ENA's FASTQ failed with HTTP 503")


@pytest.mark.parametrize(
    ("order", "first", "second", "outage"),
    [
        ("sra,ena", ("sra", _SRA_TWO_PAIRS), ("ena", _ENA_ONE_PAIR), _SRA_503),
        ("ena,sra", ("ena", _ENA_ONE_PAIR), ("sra", _SRA_TWO_PAIRS), _ENA_503),
    ],
    ids=["sra-then-ena", "ena-then-sra"],
)
def test_a_retry_stays_on_the_source_that_numbered_the_run(
    cp_ranges, monkeypatch, tmp_path, order, first, second, outage
):
    """The run's read numbering is minted from the first source's count. If that
    attempt dies before the durable copy is published, and the first source is down on
    the retry, the other source's different count cannot reuse the numbering, so the
    retry must not ask it: the run waits for the source that numbered it, and the step
    retries rather than failing every run on the numbering guard."""
    (first_source, first_rows), (second_source, second_rows) = first, second
    fakes = _Sources(
        **{first_source: {"SRR001": first_rows}, second_source: {"SRR001": second_rows}},
        portal={"SRR001": (None, None, "SINGLE")},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources=order)
    _killed_after_the_mint(monkeypatch)
    with pytest.raises(MemoryError):
        _run(inputs, tmp_path / "ws1")
    assert cp_ranges[10].sequence_idx_stop - cp_ranges[10].sequence_idx_start + 1 == len(first_rows)

    getattr(fakes, first_source)["SRR001"] = outage
    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws2")
    assert exc.value.transient is True, exc.value.reason
    assert f"only {first_source.upper()} was asked" in exc.value.reason
    assert second_source not in {source for source, _ in fakes.calls}

    getattr(fakes, first_source)["SRR001"] = first_rows
    outputs = _run(inputs, tmp_path / "ws3")
    assert second_source not in {source for source, _ in fakes.calls}
    assert _outcomes_by_run(outputs)["SRR001"]["reads_source"] == first_source
    assert [idx for _, idx, _ in _durable_rows(inputs.reads_staging_root, 10)] == list(
        range(10000, 10000 + len(first_rows))
    )


def test_a_pinned_source_that_fails_for_good_fails_the_run_saying_why(
    cp_ranges, monkeypatch, tmp_path
):
    """Once the run is numbered from SRA's count, SRA losing the object is the run's
    failure: ENA's copy cannot reuse the numbering, and the reason says so rather than
    leaving the operator to wonder why ENA was not asked."""
    fakes = _Sources(
        sra={"SRR001": _SRA_TWO_PAIRS},
        ena={"SRR001": _ENA_ONE_PAIR},
        portal={"SRR001": (None, None, "SINGLE")},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")
    _killed_after_the_mint(monkeypatch)
    with pytest.raises(MemoryError):
        _run(inputs, tmp_path / "ws1")

    fakes.sra["SRR001"] = duckdb.IOException(
        "IO Error: read_ncbi_sra_sequences: SRR001: HTTP HEAD error on '...' (HTTP 404 Not Found)"
    )
    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws2")

    assert exc.value.kind is FailureKind.BAD_INPUT
    assert "404" in exc.value.reason and "only SRA was asked" in exc.value.reason
    assert ("ena", "SRR001") not in fakes.calls


def test_a_record_with_nothing_numbered_pins_nothing(cp_ranges, monkeypatch, tmp_path):
    """The source is recorded before the mint, so an attempt that dies at the mint
    leaves a record with no numbering behind it. Nothing then binds the run to that
    source, and a retry falls back from it as a first attempt would."""
    fakes = _Sources(
        sra={"SRR001": _SRA_TWO_PAIRS},
        ena={"SRR001": _ENA_ONE_PAIR},
        portal={"SRR001": (None, None, "SINGLE")},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")
    real_mint = retry_module.mint_sequence_range

    async def _dies(**kwargs):
        raise MemoryError("killed at the mint")

    monkeypatch.setattr(retry_module, "mint_sequence_range", _dies)
    with pytest.raises(MemoryError):
        _run(inputs, tmp_path / "ws1")
    monkeypatch.setattr(retry_module, "mint_sequence_range", real_mint)
    fakes.sra["SRR001"] = duckdb.IOException(
        "IO Error: read_ncbi_sra_sequences: SRR001: HTTP HEAD error on '...' (HTTP 404 Not Found)"
    )

    outputs = _run(inputs, tmp_path / "ws2")

    assert _outcomes_by_run(outputs)["SRR001"]["reads_source"] == "ena"


@pytest.mark.parametrize("published", [False, True], ids=["before-publish", "beside-reads"])
@pytest.mark.parametrize("ticket", [_WORK_TICKET_IDX, 99], ids=["this-ticket", "another-ticket"])
def test_a_damaged_source_record_fails_loud_naming_its_file(
    monkeypatch, tmp_path, ticket, published
):
    """The record is written whole, so a damaged one was changed by something else.
    Whichever ticket it claims, and whether or not the run's reads are already
    published beside it, the step stops naming the file instead of guessing where the
    run's reads came from."""
    _Sources(sra={"SRR001": _SRA_ROWS}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra")
    record = compute_read_source_path(inputs.reads_staging_root, 10)
    record.parent.mkdir(parents=True)
    if published:
        _write_intermediate(compute_reads_staging_path(inputs.reads_staging_root, 10), _GOOD_ROWS)
    record.write_text(f'{{"work_ticket_idx": {ticket}, "outc')

    with pytest.raises(ValueError, match="read_source.json") as exc:
        _run(inputs, tmp_path / "ws")
    assert "prep_sample 10" in str(exc.value)


def test_the_source_record_is_written_whole(cp_ranges, monkeypatch, tmp_path):
    """Written through a temporary file and a rename, like the durable copy: a write
    that fails before the rename leaves neither a record for a retry to trust nor the
    temporary file in the prep_sample's directory, which would keep a purge from
    removing it."""
    _Sources(sra={"SRR001": _SRA_ROWS}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra")
    record = compute_read_source_path(inputs.reads_staging_root, 10)
    real_replace = os.replace

    def _replace(src, dst):
        if Path(dst) == record:
            raise OSError("disk full at the rename")
        return real_replace(src, dst)

    monkeypatch.setattr(ingest_module.os, "replace", _replace)
    with pytest.raises(OSError, match="disk full"):
        _run(inputs, tmp_path / "ws1")
    assert list(record.parent.iterdir()) == []

    monkeypatch.setattr(ingest_module.os, "replace", real_replace)
    _run(inputs, tmp_path / "ws2")
    assert json.loads(record.read_text())["work_ticket_idx"] == _WORK_TICKET_IDX


def test_a_source_another_ticket_was_given_does_not_bind_this_one(cp_ranges, monkeypatch, tmp_path):
    """What binds a run to a source is this ticket's own numbering. An earlier ticket
    that died with the run's source recorded but nothing minted leaves the run free to
    come from this ticket's first source."""
    _Sources(sra={"SRR001": _SRA_ROWS}, ena={"SRR001": _ENA_ROWS}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="ena")
    other_ticket = inputs.model_copy(update={"work_ticket_idx": 99})
    real_mint = retry_module.mint_sequence_range

    async def _dies(**kwargs):
        raise MemoryError("killed at the mint")

    monkeypatch.setattr(retry_module, "mint_sequence_range", _dies)
    with pytest.raises(MemoryError):
        _run(other_ticket, tmp_path / "ws1")
    monkeypatch.setattr(retry_module, "mint_sequence_range", real_mint)

    outputs = _run(
        inputs.model_copy(update={"download_source": (DownloadSource.SRA,)}), tmp_path / "ws2"
    )

    assert _outcomes_by_run(outputs)["SRR001"]["reads_source"] == "sra"


def test_a_ticket_refused_the_run_leaves_the_numbering_tickets_source(
    cp_ranges, monkeypatch, tmp_path
):
    """Ticket 1 numbers the run from SRA's copy and dies before publishing it. Ticket 2
    for the same pool, ENA only, is refused because ticket 1 holds the numbering. It
    must be refused before it downloads anything, and must leave ticket 1's record as
    it was: re-driven, ticket 1 has to read SRA again, since only SRA's copy has the
    count its numbering covers."""
    fakes = _Sources(
        sra={"SRR001": _SRA_TWO_PAIRS},
        ena={"SRR001": _ENA_ONE_PAIR},
        portal={"SRR001": (None, None, "SINGLE")},
    ).install(monkeypatch)
    first = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")
    second = first.model_copy(
        update={"work_ticket_idx": 99, "download_source": (DownloadSource.ENA,)}
    )
    record = compute_read_source_path(first.reads_staging_root, 10)
    _killed_after_the_mint(monkeypatch)
    with pytest.raises(MemoryError):
        _run(first, tmp_path / "ws1")
    cp_ranges[10] = dataclasses.replace(
        cp_ranges[10], minted_by_work_ticket_state=WorkTicketState.FAILED.value
    )
    first_record = record.read_bytes()
    fakes.calls.clear()

    with pytest.raises(BackendFailure) as exc:
        _run(second, tmp_path / "ws2")

    assert f"ticket {_WORK_TICKET_IDX}" in exc.value.reason
    assert fakes.calls == []
    assert record.read_bytes() == first_record

    cp_ranges[10] = dataclasses.replace(
        cp_ranges[10], minted_by_work_ticket_state=WorkTicketState.PROCESSING.value
    )
    outputs = _run(first, tmp_path / "ws3")

    assert fakes.calls == [("sra", "SRR001")]
    assert _outcomes_by_run(outputs)["SRR001"]["reads_source"] == "sra"
    assert [idx for _, idx, _ in _durable_rows(first.reads_staging_root, 10)] == [10000, 10001]


# ---------------------------------------------------------------------------
# ENA: the Portal's counts
# ---------------------------------------------------------------------------


def test_ena_counts_that_agree_with_the_portal_store_the_run(fake_mint, monkeypatch, tmp_path):
    _Sources(ena={"SRR001": _ENA_ROWS}, portal={"SRR001": (1, 8, "SINGLE")}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="ena")

    outputs = _run(inputs, tmp_path / "ws")

    assert _outcomes_by_run(outputs)["SRR001"]["download_integrity_check"] == "fastq_md5"


def test_an_ena_run_read_with_an_md5_skipped_is_recorded_so(fake_mint, monkeypatch, tmp_path):
    """A run miint read without checking a file's md5 is stored, recorded as unchecked
    beside a run it checked in full."""
    _Sources(ena={"SRR001": _ENA_ROWS, "SRR002": _ENA_ROWS}, md5_skipped={"SRR002"}).install(
        monkeypatch
    )
    inputs = _inputs(tmp_path, [(10, "SRR001"), (11, "SRR002")], sources="ena")

    outputs = _run(inputs, tmp_path / "ws")

    by_run = _outcomes_by_run(outputs)
    assert by_run["SRR001"]["download_integrity_check"] == "fastq_md5"
    assert by_run["SRR002"]["download_integrity_check"] == "fastq_md5_skipped"


def test_ena_counts_that_disagree_with_the_portal_refuse_the_run(fake_mint, monkeypatch, tmp_path):
    """Each FASTQ passing its md5 does not show that ENA's copy is the whole run; for a
    run that is not paired, only the Portal's counts show it. A disagreement refuses
    ENA's copy as it refuses SRA's."""
    _Sources(ena={"SRR001": _ENA_ROWS}, portal={"SRR001": (2, 12, "SINGLE")}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="ena")

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")

    assert exc.value.kind is FailureKind.BAD_INPUT
    assert exc.value.reason.startswith("ENA run SRR001")
    assert "read_count 2" in exc.value.reason and "base_count 12" in exc.value.reason
    assert fake_mint == []


# ---------------------------------------------------------------------------
# A run is stored all paired or all single-end
# ---------------------------------------------------------------------------


def _pair(spot: int, index: int) -> tuple:
    return (index, f"SRR001.{spot}", "ACGT", [30] * 4, "TTTT", [30] * 4)


# SRA returns every spot, the unpaired spot 2 with `sequence2` NULL; ENA's `_1`/`_2`
# FASTQs hold only the pairs, numbered from 1. The Portal lists three FASTQs for it.
_SRA_SPOTS = [_pair(1, 1), (2, "SRR001.2", "GG", [30] * 2, None, None), _pair(3, 3)]
_ENA_PAIRS = [_pair(1, 1), _pair(3, 2)]
_PAIRED_PORTAL = (3, 18, "PAIRED", 3)


def _stored_reads(staging_root, prep_sample_idx) -> list[tuple]:
    path = compute_reads_staging_path(staging_root, prep_sample_idx)
    with duckdb.connect(":memory:") as conn:
        return conn.execute(
            f"SELECT * FROM read_parquet('{parquet_source(path)}') ORDER BY sequence_idx"
        ).fetchall()


@pytest.mark.parametrize("source", ["sra", "ena"])
def test_a_paired_run_stores_only_its_pairs(fake_mint, monkeypatch, tmp_path, capsys, source):
    """SRA's copy of a paired run with an unpaired spot passes the Portal check on all
    three spots and stores its two pairs, numbered densely; ENA's copy, which has only
    the pairs, stores the same rows. Either way the dropped spot is logged."""
    _Sources(
        sra={"SRR001": _SRA_SPOTS}, ena={"SRR001": _ENA_PAIRS}, portal={"SRR001": _PAIRED_PORTAL}
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources=source)

    outputs = _run(inputs, tmp_path / "ws")

    assert fake_mint == [(10, 2)]
    assert _stored_reads(inputs.reads_staging_root, 10) == [
        (10, 10000, "SRR001.1", "ACGT", [30] * 4, "TTTT", [30] * 4),
        (10, 10001, "SRR001.3", "ACGT", [30] * 4, "TTTT", [30] * 4),
    ]
    check = "portal_counts" if source == "sra" else "fastq_md5"
    assert _outcomes_by_run(outputs)["SRR001"]["download_integrity_check"] == check
    logged = {
        "sra": "SRR001: dropping 1 unpaired spots of 3; storing 2 pairs from SRA",
        "ena": "SRR001: dropping ENA's unpaired spots (Portal read_count 3); storing 2 pairs",
    }
    assert logged[source] in capsys.readouterr().err


def test_intermediate_counts_pairs_are_the_rows_pairs_only_keeps(tmp_path):
    """When a paired run drops its unpaired spots, its mint is sized by the pair count,
    which must equal the number of rows that `write_read_parts` keeps under
    `Mates.PAIRS_ONLY`. The fetch fakes above return their own counts for SRA, so
    this runs the real count on SRA's shape."""
    from qiita_compute_orchestrator.read_staging import Mates, count_kept_rows

    intermediate = tmp_path / "SRR001.parquet"
    _write_intermediate(intermediate, _SRA_SPOTS)

    assert ingest_module._intermediate_counts(intermediate) == (3, 2, 18)
    with duckdb.connect(":memory:") as conn:
        assert count_kept_rows(conn, intermediate, Mates.PAIRS_ONLY) == 2


@pytest.mark.parametrize(
    ("source", "read_count"), [("ena", 2), ("ena", 4), ("ena", 0), ("ena", 1), ("sra", 0)]
)
def test_a_paired_run_logs_no_drop_unless_one_is_shown(
    fake_mint, monkeypatch, tmp_path, capsys, source, read_count
):
    """The Portal's read_count for a paired run is its spots or its reads (2 per pair), so
    either one matching ENA's pairs means nothing was dropped, and a count at or below the
    pairs (0 when the Portal has none) shows no drop either. SRA logs only the unpaired
    spots it measured, of which these pairs have none."""
    _Sources(
        sra={"SRR001": _ENA_PAIRS},
        ena={"SRR001": _ENA_PAIRS},
        portal={"SRR001": (read_count, 16, "PAIRED", 3)},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources=source)

    _run(inputs, tmp_path / "ws")

    assert fake_mint == [(10, 2)]
    assert "dropping" not in capsys.readouterr().err


def test_a_short_ena_copy_of_a_two_file_paired_run_is_refused(fake_mint, monkeypatch, tmp_path):
    """With only `_1`/`_2` listed, ENA's copy holds every spot the Portal counts, so the
    counts still show a copy cut short where no `fastq_md5` would."""
    _Sources(ena={"SRR001": _ENA_PAIRS}, portal={"SRR001": (4, 32, "PAIRED", 2)}).install(
        monkeypatch
    )
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="ena")

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")

    assert exc.value.kind is FailureKind.BAD_INPUT
    assert "read_count 4 and base_count 32" in exc.value.reason
    assert fake_mint == []


@pytest.mark.parametrize(
    ("read_count", "bases"), [(2, 16), (99, 999)], ids=["counts-agree", "counts-disagree"]
)
def test_enas_uncompared_pairs_read_without_an_md5_are_refused(
    fake_mint, monkeypatch, tmp_path, read_count, bases
):
    """ENA's pairs of a three-FASTQ paired run are not compared with the Portal's counts,
    so a copy miint read without an md5 check, though the Portal lists one `fastq_md5`
    per FASTQ (a mate's empty digest, say), would have neither check: it is refused,
    whatever the Portal's counts, and the reason names the source that would store it."""
    _Sources(
        ena={"SRR001": _ENA_PAIRS},
        portal={"SRR001": (read_count, bases, "PAIRED", 3)},
        md5_skipped={"SRR001"},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="ena")

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")

    assert exc.value.kind is FailureKind.BAD_INPUT
    assert exc.value.reason.startswith(
        "ENA run SRR001: the ENA Portal lists 3 FASTQs for this run. "
    )
    assert "miint read at least one of the run's files without an md5 check" in exc.value.reason
    assert "Adding sra to the ticket's download_source lets SRA's copy be tried" in (
        exc.value.reason
    )
    assert fake_mint == []


@pytest.mark.parametrize("unchecked", [1, 2])
def test_enas_uncompared_pairs_with_a_file_read_unchecked_are_refused_unread(
    fake_mint, monkeypatch, tmp_path, unchecked
):
    """When the Portal's record leaves a file miint reads with no digest to check
    (`_unchecked_fastqs`), ENA's uncompared copy is refused before any file is fetched, as
    the copy above is after its read."""
    fakes = _Sources(
        ena={"SRR001": _ENA_PAIRS}, portal={"SRR001": (2, 16, "PAIRED", 3, unchecked)}
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="ena")

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")

    assert fakes.calls == []
    assert exc.value.kind is FailureKind.BAD_INPUT
    assert exc.value.reason.startswith(
        "ENA run SRR001: the ENA Portal lists 3 FASTQs for this run. "
    )
    assert (
        f"the Portal gives no fastq_md5 digest for {unchecked} of the files miint reads, so "
        "miint would read them without an md5 check" in exc.value.reason
    )
    assert "Adding sra to the ticket's download_source lets SRA's copy be tried" in (
        exc.value.reason
    )
    assert fake_mint == []


def test_enas_uncompared_pairs_with_an_empty_md5_are_refused_unread(
    fake_mint, portal_searches, monkeypatch, tmp_path
):
    """A three-FASTQ paired run whose Portal record lists `<md5>;;<md5>`, in the Portal's
    order (`<run>.fastq.gz` first), has no digest for `_1`, a file miint reads, so it is
    refused before any file is fetched."""
    counts, _, _ = portal_searches
    counts["SRR001"] = (
        2,
        16,
        "PAIRED",
        "h/SRR001.fastq.gz;h/SRR001_1.fastq.gz;h/SRR001_2.fastq.gz",
        "a" * 32 + ";;" + "b" * 32,
    )
    fakes = _Sources(ena={"SRR001": _ENA_PAIRS})
    monkeypatch.setattr(ingest_module, "_stage_run_reads", fakes.stage_ena)

    with pytest.raises(BackendFailure) as exc:
        _run(_inputs(tmp_path, [(10, "SRR001")], sources="ena"), tmp_path / "ws")

    assert fakes.calls == []
    assert exc.value.kind is FailureKind.BAD_INPUT
    assert "no fastq_md5 digest for 1 of the files miint reads" in exc.value.reason
    assert fake_mint == []


@pytest.mark.parametrize(
    ("fastq_ftp", "fastq_md5"),
    [
        (";".join(_RUN_1_2), f";{_MD5_B};{_MD5_C}"),
        (";".join((*_RUN_1_2[1:], _RUN_1_2[0])), f"{_MD5_B};{_MD5_C};"),
    ],
    ids=["portal-order", "third-file-last"],
)
def test_enas_uncompared_pairs_with_an_empty_md5_on_the_third_fastq_are_stored(
    fake_mint, portal_searches, monkeypatch, tmp_path, fastq_ftp, fastq_md5
):
    """An empty digest on the third FASTQ, which miint does not read, leaves both files it
    reads checked (`_unchecked_fastqs`), so the run is read and stored `fastq_md5`."""
    counts, _, _ = portal_searches
    counts["SRR001"] = (2, 16, "PAIRED", fastq_ftp, fastq_md5)
    fakes = _Sources(ena={"SRR001": _ENA_PAIRS})
    monkeypatch.setattr(ingest_module, "_stage_run_reads", fakes.stage_ena)

    outputs = _run(_inputs(tmp_path, [(10, "SRR001")], sources="ena"), tmp_path / "ws")

    assert fakes.calls == [("ena", "SRR001")]
    assert fake_mint == [(10, 2)]
    assert _outcomes_by_run(outputs)["SRR001"]["download_integrity_check"] == "fastq_md5"


def test_enas_uncompared_refusal_names_no_next_step_under_the_portal_override(
    fake_mint, monkeypatch, tmp_path
):
    """Under `MIINT_ENA_PORTAL_URL_BASE` SRA is never tried (`_sources_to_try`), so an
    ENA-only ticket is not told to add it."""
    monkeypatch.setenv(MIINT_ENA_PORTAL_URL_BASE_VAR, f"http://{LOOPBACK_HOST}:9/portal/api")
    _Sources(ena={"SRR001": _ENA_PAIRS}, portal={"SRR001": (*_PAIRED_PORTAL, 1)}).install(
        monkeypatch
    )

    with pytest.raises(BackendFailure) as exc:
        _run(_inputs(tmp_path, [(10, "SRR001")], sources="ena"), tmp_path / "ws")

    assert "no fastq_md5 digest for 1 of the files miint reads" in exc.value.reason
    assert "download_source" not in exc.value.reason


def test_enas_unread_uncompared_pairs_fall_back_to_sra(fake_mint, monkeypatch, tmp_path):
    """The up-front refusal is ENA's alone: SRA's copy is stored, and with SRA already
    named the reason does not suggest adding it."""
    fakes = _Sources(
        sra={"SRR001": _SRA_SPOTS},
        ena={"SRR001": _ENA_PAIRS},
        portal={"SRR001": (*_PAIRED_PORTAL, 1)},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="ena,sra")

    outputs = _run(inputs, tmp_path / "ws")

    assert fakes.calls == [("sra", "SRR001")]
    assert _outcomes_by_run(outputs)["SRR001"]["download_integrity_check"] == "portal_counts"


def test_enas_uncompared_refusal_names_no_next_step_when_sra_was_asked(
    fake_mint, monkeypatch, tmp_path
):
    _Sources(
        sra={"SRR001": duckdb.IOException("read_ncbi_sra_sequences: SRR001: HTTP 404")},
        ena={"SRR001": _ENA_PAIRS},
        portal={"SRR001": (*_PAIRED_PORTAL, 1)},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")

    assert "no fastq_md5 digest for 1 of the files miint reads" in exc.value.reason
    assert "download_source" not in exc.value.reason


def test_enas_refused_uncompared_pairs_fall_back_to_sra(fake_mint, monkeypatch, tmp_path):
    """The refusal is ENA's alone: SRA's copy, compared with the Portal's counts, is
    stored."""
    fakes = _Sources(
        sra={"SRR001": _SRA_SPOTS},
        ena={"SRR001": _ENA_PAIRS},
        portal={"SRR001": _PAIRED_PORTAL},
        md5_skipped={"SRR001"},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="ena,sra")

    outputs = _run(inputs, tmp_path / "ws")

    assert fakes.calls == [("ena", "SRR001"), ("sra", "SRR001")]
    assert fake_mint == [(10, 2)]
    outcome = _outcomes_by_run(outputs)["SRR001"]
    assert outcome["download_integrity_check"] == "portal_counts"


def test_enas_compared_pairs_read_without_an_md5_are_stored(fake_mint, monkeypatch, tmp_path):
    """A two-FASTQ paired run's copy is compared with the Portal's counts, so a skipped
    md5 alone does not refuse it."""
    _Sources(
        ena={"SRR001": _ENA_PAIRS},
        portal={"SRR001": (2, 16, "PAIRED", 2)},
        md5_skipped={"SRR001"},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="ena")

    outputs = _run(inputs, tmp_path / "ws")

    assert fake_mint == [(10, 2)]
    check = _outcomes_by_run(outputs)["SRR001"]["download_integrity_check"]
    assert check == "fastq_md5_skipped"


@pytest.mark.parametrize("unchecked", [0, 3], ids=["skip-reported", "md5s-not-one-per-file"])
def test_enas_copy_of_a_single_three_file_run_read_without_an_md5_is_stored(
    fake_mint, monkeypatch, tmp_path, unchecked
):
    """Only a PAIRED run's ENA copy goes uncompared (`_is_uncompared_ena_copy`); a SINGLE
    run listing three FASTQs is compared when the Portal has counts, so an md5 miint
    skipped, or a `fastq_md5` list miint cannot match to the files, refuses nothing: with
    no Portal counts either, it is stored and recorded unchecked."""
    fakes = _Sources(
        ena={"SRR001": _ENA_ROWS},
        portal={"SRR001": (None, None, "SINGLE", 3, unchecked)},
        md5_skipped={"SRR001"},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="ena")

    outputs = _run(inputs, tmp_path / "ws")

    assert fakes.calls == [("ena", "SRR001")]
    assert fake_mint == [(10, 1)]
    check = _outcomes_by_run(outputs)["SRR001"]["download_integrity_check"]
    assert check == "fastq_md5_skipped"


def test_enas_unpaired_copy_of_a_single_three_file_run_is_compared(
    fake_mint, monkeypatch, tmp_path
):
    """Of a run the Portal does not call PAIRED, miint reads only the first FASTQ listed,
    which can be the unpaired `<run>.fastq.gz` (DRR453835: one read of its five). That copy
    has no pairs, so the third file does not excuse it from the count check."""
    unpaired = [(1, "SRR001.2", "GG", [30] * 2, None, None)]
    _Sources(ena={"SRR001": unpaired}, portal={"SRR001": (3, 18, "SINGLE", 3)}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="ena")

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")

    assert "read_count 3 and base_count 18" in exc.value.reason
    assert fake_mint == []


def test_a_single_run_mostly_of_pairs_stores_only_them(fake_mint, monkeypatch, tmp_path):
    """The Portal calls some runs SINGLE whose files hold mostly pairs (SRR30783722), so
    the pairs decide."""
    _Sources(sra={"SRR001": _SRA_SPOTS}, portal={"SRR001": (3, 18, "SINGLE", 3)}).install(
        monkeypatch
    )
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra")

    _run(inputs, tmp_path / "ws")

    assert fake_mint == [(10, 2)]
    assert [r[2] for r in _stored_reads(inputs.reads_staging_root, 10)] == [
        "SRR001.1",
        "SRR001.3",
    ]


def test_a_run_that_is_not_paired_keeps_every_read(fake_mint, monkeypatch, tmp_path):
    single = [
        (1, "SRR001.1", "ACGT", [30] * 4, None, None),
        (2, "SRR001.2", "GG", [30] * 2, None, None),
    ]
    _Sources(sra={"SRR001": single}, portal={"SRR001": (2, 6, "SINGLE")}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra")

    _run(inputs, tmp_path / "ws")

    assert fake_mint == [(10, 2)]
    assert [r[2] for r in _stored_reads(inputs.reads_staging_root, 10)] == [
        "SRR001.1",
        "SRR001.2",
    ]


# SRR9000037's shape: one pair among ten spots.
_MOSTLY_UNPAIRED = [_pair(1, 1)] + [
    (i, f"SRR001.{i}", "GG", [30] * 2, None, None) for i in range(2, 11)
]


def test_a_run_mostly_unpaired_stores_every_spot_single_end(
    fake_mint, monkeypatch, tmp_path, capsys
):
    """Its pairs would leave most spots behind, so every spot is kept, numbered as the
    source numbered it, and the pair's mate is dropped."""
    _Sources(sra={"SRR001": _MOSTLY_UNPAIRED}, portal={"SRR001": (10, 26, "SINGLE")}).install(
        monkeypatch
    )
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra")

    outputs = _run(inputs, tmp_path / "ws")

    assert fake_mint == [(10, 10)]
    stored = _stored_reads(inputs.reads_staging_root, 10)
    assert [(r[1], r[2], r[3], r[5], r[6]) for r in stored] == [
        (10000 + i - 1, f"SRR001.{i}", "ACGT" if i == 1 else "GG", None, None) for i in range(1, 11)
    ]
    assert _outcomes_by_run(outputs)["SRR001"]["download_integrity_check"] == "portal_counts"
    assert "storing 10 spots single-end from SRA, dropping the mates of its 1 pairs" in (
        capsys.readouterr().err
    )


@pytest.mark.parametrize("layout", [None, "", "UNKNOWN", "paired", "Single"])
def test_a_layout_other_than_paired_or_single_is_refused_by_both_sources(
    fake_mint, monkeypatch, tmp_path, layout
):
    """The layout decides which reads are stored, so a value other than the two that the
    Portal gives, in another case too (`_checked_layout`), is named, and neither copy is
    read."""
    fakes = _Sources(
        sra={"SRR001": _SRA_SPOTS},
        ena={"SRR001": _ENA_PAIRS},
        portal={"SRR001": (3, 18, layout, 3)},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")

    assert f"library_layout {layout!r}, neither PAIRED nor SINGLE" in exc.value.reason
    assert "SRA run SRR001" in exc.value.reason and "ENA run SRR001" in exc.value.reason
    assert fakes.calls == []
    assert fake_mint == []


def test_a_paired_run_mostly_unpaired_still_stores_only_its_pairs(fake_mint, monkeypatch, tmp_path):
    _Sources(sra={"SRR001": _MOSTLY_UNPAIRED}, portal={"SRR001": (10, 26, "PAIRED")}).install(
        monkeypatch
    )
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra")

    _run(inputs, tmp_path / "ws")

    assert fake_mint == [(10, 1)]
    assert _stored_reads(inputs.reads_staging_root, 10) == [
        (10, 10000, "SRR001.1", "ACGT", [30] * 4, "TTTT", [30] * 4)
    ]


@pytest.mark.parametrize(
    ("layout", "spots", "paired", "pairs_only"),
    [
        ("PAIRED", 10, 0, True),
        ("PAIRED", 10, 1, True),
        ("SINGLE", 3, 2, True),
        ("SINGLE", 4, 2, False),
        ("SINGLE", 10, 1, False),
        ("SINGLE", 2, 0, False),
    ],
)
def test_stores_pairs_only(layout, spots, paired, pairs_only):
    """PAIRED, else a strict majority of pairs: a tie stores single-end."""
    assert ingest_module._stores_pairs_only(layout, spots, paired) is pairs_only


def test_a_paired_run_sra_holds_unpaired_is_stored_from_enas_pairs(
    fake_mint, monkeypatch, tmp_path
):
    """NCBI can hold a run ENA took in as unpaired spots that ENA's FASTQs pair
    (ERR10360961): SRA's copy has no pairs, so the run comes from ENA."""
    unpaired = [(i, f"SRR001.{i}", "ACG", [30] * 3, None, None) for i in (1, 2)]
    fakes = _Sources(
        sra={"SRR001": unpaired},
        ena={"SRR001": _ENA_PAIRS},
        portal={"SRR001": (2, 6, "PAIRED", 3)},
    ).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")

    outputs = _run(inputs, tmp_path / "ws")

    assert fakes.calls == [("sra", "SRR001"), ("ena", "SRR001")]
    assert _outcomes_by_run(outputs)["SRR001"]["reads_source"] == "ena"
    assert fake_mint == [(10, 2)]


def test_a_paired_run_with_no_pairs_from_any_source_is_refused(fake_mint, monkeypatch, tmp_path):
    unpaired = [(1, "SRR001.1", "ACG", [30] * 3, None, None)]
    _Sources(sra={"SRR001": unpaired}, portal={"SRR001": (1, 3, "PAIRED")}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra")

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")

    assert exc.value.kind is FailureKind.BAD_INPUT
    assert "zero read pairs" in exc.value.reason
    assert fake_mint == []


@pytest.mark.parametrize("prefix", ["duckdb_seq_read", "aspera_seq_read"])
def test_a_fastq_url_that_is_not_gzip_is_permanent(prefix, fake_mint, monkeypatch, tmp_path):
    """A page or an empty body where the FASTQ should be needs ENA's side to change."""

    def _fake(run_accession, download_method, intermediate_path, duckdb_tmp, memory_gb, threads):
        raise duckdb.IOException(
            f"IO Error: {prefix}: 'https://ftp.sra.ebi.ac.uk/vol1/fastq/ERR119/005/ERR1198585/"
            "ERR1198585_2.fastq.gz' is not gzip data"
        )

    monkeypatch.setattr(ingest_module, "_stage_run_reads", _fake)
    inputs = _inputs(tmp_path, [(10, "ERR001")])

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")
    assert exc.value.kind == FailureKind.BAD_INPUT
    assert "is not gzip data" in exc.value.reason


class _PageHandler(BaseHTTPRequestHandler):
    """Answers every GET with an HTML page, as ENA's file server answered ERR1198585_2."""

    _BODY = b"<html><body>Index of /</body></html>"

    def do_HEAD(self) -> None:
        self.send_response(200)
        self.send_header("Content-Length", str(len(self._BODY)))
        self.end_headers()

    def do_GET(self) -> None:
        self.do_HEAD()
        self.wfile.write(self._BODY)

    def log_message(self, *args) -> None:
        pass


def test_miints_error_for_a_page_in_place_of_a_fastq_is_permanent():
    """The staged miint's own error for a `.fastq.gz` URL serving a page classifies
    permanent: it must carry the "is not gzip data" marker (duckdb-miint#460), not the
    truncated-gzip one a retry is spent on."""
    with serve_on_loopback(_PageHandler) as port, open_miint_conn() as conn:
        with pytest.raises(duckdb.Error) as raised:
            conn.execute(
                "SELECT count(*) FROM read_fastx(?)",
                [f"http://{LOOPBACK_HOST}:{port}/R_1.fastq.gz"],
            ).fetchall()

    failure = ingest_module._classify_ena_fetch_error(
        "R", raised.value, step_name=ingest_module.YAML_STEP_NAME
    )
    assert failure.kind == FailureKind.BAD_INPUT, failure.reason
    assert ingest_module._is_permanent_fetch_error(raised.value)


# ---------------------------------------------------------------------------
# A run numbered by code that recorded no source
# ---------------------------------------------------------------------------


def _numbered_by_this_ticket_without_a_record(cp_ranges, inputs, count):
    """A range this ticket minted, the prep_sample's directory, and no
    `read_source.json`: what an attempt that reads ENA without writing a record leaves
    (one started before records were written)."""
    cp_ranges[10] = MintedSequenceRange(
        prep_sample_idx=10,
        sequence_idx_start=10000,
        sequence_idx_stop=10000 + count - 1,
        minted_by_work_ticket_idx=_WORK_TICKET_IDX,
        minted_by_work_ticket_state="processing",
    )
    compute_reads_staging_path(inputs.reads_staging_root, 10).parent.mkdir(parents=True)


def test_a_run_numbered_before_sources_were_recorded_stays_on_ena(cp_ranges, monkeypatch, tmp_path):
    """A range this ticket minted with no record of this ticket's beside it was minted
    from ENA's count, so the retry asks only ENA."""
    fakes = _Sources(sra={"SRR001": _SRA_ROWS}, ena={"SRR001": _ENA_ROWS}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")
    _numbered_by_this_ticket_without_a_record(cp_ranges, inputs, len(_ENA_ROWS))

    outputs = _run(inputs, tmp_path / "ws")

    assert fakes.calls == [("ena", "SRR001")]
    assert _outcomes_by_run(outputs)["SRR001"]["reads_source"] == "ena"


@pytest.mark.parametrize("state", [WorkTicketState.COMPLETED, WorkTicketState.FAILED])
def test_an_out_of_date_attempt_of_the_numbering_ticket_fetches_nothing(
    cp_ranges, monkeypatch, tmp_path, state
):
    """An attempt of the ticket that numbered the run, once that ticket is no longer
    running (an orphaned job outliving the attempt that ended it), is out of date and
    is refused at the mint. It is refused before it downloads, too, and leaves the
    record as it was."""
    fakes = _Sources(sra={"SRR001": _SRA_ROWS}, ena={"SRR001": _ENA_ROWS}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")
    _numbered_by_this_ticket_without_a_record(cp_ranges, inputs, len(_SRA_ROWS))
    cp_ranges[10] = dataclasses.replace(cp_ranges[10], minted_by_work_ticket_state=state.value)

    with pytest.raises(BackendFailure) as exc:
        _run(inputs, tmp_path / "ws")

    assert "no longer running" in exc.value.reason
    assert fakes.calls == []
    assert not compute_read_source_path(inputs.reads_staging_root, 10).exists()


def test_another_tickets_record_beside_this_tickets_numbering_is_not_read_as_ena(
    cp_ranges, monkeypatch, tmp_path
):
    """Only a range with no record at all is the old code's, and so ENA's. A record
    another ticket wrote says nothing about which copy this ticket numbered, so the
    retry asks the sources in order, and the numbering guard refuses a copy whose
    count differs."""
    fakes = _Sources(sra={"SRR001": _SRA_ROWS}, ena={"SRR001": _ENA_ROWS}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")
    _numbered_by_this_ticket_without_a_record(cp_ranges, inputs, len(_SRA_ROWS))
    ingest_module._write_read_source(
        compute_read_source_path(inputs.reads_staging_root, 10),
        ingest_module._ReadSource(
            work_ticket_idx=99,
            outcome=StoredRunOutcome(
                prep_sample_idx=10,
                ena_run_accession="SRR001",
                reads_source=DownloadSource.ENA,
                download_integrity_check=IntegrityCheck.FASTQ_MD5,
            ),
        ),
    )

    outputs = _run(inputs, tmp_path / "ws")

    assert fakes.calls == [("sra", "SRR001")]
    assert _outcomes_by_run(outputs)["SRR001"]["reads_source"] == "sra"


@pytest.mark.parametrize("directory", [False, True], ids=["fresh", "directory-but-no-range"])
def test_a_run_nothing_numbered_still_tries_sra_first(cp_ranges, monkeypatch, tmp_path, directory):
    fakes = _Sources(sra={"SRR001": _SRA_ROWS}, ena={"SRR001": _ENA_ROWS}).install(monkeypatch)
    inputs = _inputs(tmp_path, [(10, "SRR001")], sources="sra,ena")
    if directory:
        compute_reads_staging_path(inputs.reads_staging_root, 10).parent.mkdir(parents=True)

    outputs = _run(inputs, tmp_path / "ws")

    assert fakes.calls == [("sra", "SRR001")]
    assert _outcomes_by_run(outputs)["SRR001"]["reads_source"] == "sra"


def _portal_stand_in(layout: str, files: dict[str, bytes], md5s: list[str]):
    """A Portal API stand-in for `MIINT_ENA_PORTAL_URL_BASE`: answers miint's `read_run`
    search for any run with `layout`, `files` (FASTQ name to bytes, served under
    `/fastq/`) and `md5s` as its `fastq_md5`; any other path answers 404."""
    from http.server import BaseHTTPRequestHandler

    from qiita_common.testing.loopback import serve_on_loopback

    class _Handler(BaseHTTPRequestHandler):
        def _search(self):
            host, port = self.server.server_address[:2]
            return _portal_search_body(
                self.path,
                lambda acc: [
                    {
                        "run_accession": acc,
                        "library_layout": layout,
                        "fastq_ftp": ";".join(f"http://{host}:{port}/fastq/{n}" for n in files),
                        "fastq_bytes": ";".join(str(len(b)) for b in files.values()),
                        "fastq_md5": ";".join(md5s),
                    }
                ],
            )

        def _respond(self, head_only: bool):
            if self.path.startswith("/portal/api/search"):
                body, status = self._search(), 200
            elif (data := files.get(self.path.removeprefix("/fastq/"))) is not None:
                body, status = data, 200
            else:
                body, status = b"", 404
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if not head_only:
                self.wfile.write(body)

        def do_HEAD(self):
            self._respond(head_only=True)

        def do_GET(self):
            self._respond(head_only=False)

        def log_message(self, *args):
            pass

    return serve_on_loopback(_Handler)


@functools.cache
def _fastq_gz(run: str, spots: int) -> bytes:
    """A gzipped FASTQ of `spots` reads named `<run>.<spot>`. Cached, so a file and the
    md5 a test lists for it are the same bytes."""
    with tempfile.TemporaryDirectory() as d, ingest_module.open_miint_conn() as conn:
        path = Path(d) / "x.fastq.gz"
        conn.execute(
            "COPY (SELECT ? || '.' || i AS read_id, 'ACGT' AS sequence1, "
            "repeat([40::UTINYINT], 4) AS qual1 FROM range(1, ? + 1) t(i) ORDER BY i) "
            f"TO '{path}' (FORMAT FASTQ, COMPRESSION 'gzip')",
            [run, spots],
        )
        return path.read_bytes()


def _run_files(layout: str, empty_r2: bool = False) -> dict[str, bytes]:
    if layout == "SINGLE":
        return {"ERR1.fastq.gz": _fastq_gz("ERR1", 3)}
    r2 = gzip.compress(b"", mtime=0) if empty_r2 else _fastq_gz("ERR1", 3)
    return {"ERR1_1.fastq.gz": _fastq_gz("ERR1", 3), "ERR1_2.fastq.gz": r2}


def _md5(body: bytes) -> str:
    import hashlib

    return hashlib.md5(body, usedforsecurity=False).hexdigest()


def _all_md5s(files: dict[str, bytes]) -> list[str]:
    return [_md5(b) for b in files.values()]


@pytest.mark.parametrize(
    ("layout", "empty_r2", "md5s", "skipped"),
    [
        ("SINGLE", False, _all_md5s, False),
        ("SINGLE", False, lambda files: [""], True),
        ("PAIRED", False, _all_md5s, False),
        ("PAIRED", False, lambda files: [_md5(files["ERR1_1.fastq.gz"]), ""], True),
        ("PAIRED", False, lambda files: [_md5(files["ERR1_1.fastq.gz"])], True),
        ("PAIRED", True, _all_md5s, True),
    ],
    ids=[
        "single-checked",
        "single-no-md5",
        "paired-checked",
        "one-mate-no-md5",
        "not-one-per-file",
        "empty-second-file",
    ],
)
def test_a_file_miint_read_without_its_md5_is_reported(
    monkeypatch, tmp_path, layout, empty_r2, md5s, skipped
):
    """miint reads a file ENA lists no md5 for, every file of a run whose `fastq_md5`
    does not list one per file, or a paired run's empty second file (reading the run
    as single-end), and reports each in `miint_warnings()`; the run's reads are staged
    either way, and `_stage_run_reads` says whether any went unchecked."""
    intermediate = tmp_path / "ERR1.parquet"
    files = _run_files(layout, empty_r2)
    with _portal_stand_in(layout, files, md5s(files)) as port:
        monkeypatch.setenv(
            MIINT_ENA_PORTAL_URL_BASE_VAR, f"http://{LOOPBACK_HOST}:{port}/portal/api"
        )
        md5_skipped = ingest_module._stage_run_reads(
            "ERR1", "http", intermediate, tmp_path / "tmp", 1, 1
        )

    assert md5_skipped is skipped
    assert ingest_module._intermediate_counts(intermediate)[0] == 3


def _three_file_paired_run() -> dict[str, bytes]:
    """A PAIRED run's files in the Portal's order: `<run>.fastq.gz` first."""
    return {"ERR1.fastq.gz": _fastq_gz("ERR1", 1), **_run_files("PAIRED")}


def _three_unnamed_files() -> dict[str, bytes]:
    """Three FASTQs whose names do not single out a `_1` and a `_2`, each with bytes, and
    so a digest, of its own: the second is recompressed and the third holds one more read."""
    reads = _fastq_gz("ERR1", 3)
    return {
        "ERR1x.fastq.gz": reads,
        "ERR1y.fastq.gz": gzip.compress(gzip.decompress(reads), mtime=1),
        "ERR1z.fastq.gz": _fastq_gz("ERR1", 4),
    }


@pytest.mark.parametrize(
    ("layout", "run_files", "md5s", "unchecked"),
    [
        ("PAIRED", _three_file_paired_run, lambda d: ["", d[1], d[2]], 0),
        ("PAIRED", _three_file_paired_run, lambda d: [d[0], "", d[2]], 1),
        ("PAIRED", _three_file_paired_run, lambda d: [d[0], d[1]], 2),
        ("PAIRED", _three_file_paired_run, lambda d: [*d, ""], 0),
        ("PAIRED", _three_unnamed_files, lambda d: [d[0], d[1], ""], 0),
        ("PAIRED", _three_unnamed_files, lambda d: ["", d[1], d[2]], 1),
        ("SINGLE", _three_unnamed_files, lambda d: [d[0], "", ""], 0),
        ("SINGLE", _three_unnamed_files, lambda d: ["", d[1], d[2]], 1),
        ("PAIRED", _three_unnamed_files, lambda d: [d[0], d[1]], 2),
        ("SINGLE", _three_unnamed_files, lambda d: [d[0]], 1),
    ],
    ids=[
        "third-file-empty",
        "r1-empty",
        "r2-missing",
        "trailing-empty",
        "unnamed-third-empty",
        "unnamed-first-empty",
        "single-rest-empty",
        "single-first-empty",
        "unnamed-short-list",
        "single-short-list",
    ],
)
def test_unchecked_fastqs_agrees_with_what_miint_checks(
    monkeypatch, tmp_path, layout, run_files, md5s, unchecked
):
    """`_unchecked_fastqs`, read from the Portal record, matches what miint reports for the
    same record when it reads a run listing three FASTQs."""
    files = run_files()
    with _portal_stand_in(layout, files, md5s(_all_md5s(files))) as port:
        monkeypatch.setenv(
            MIINT_ENA_PORTAL_URL_BASE_VAR, f"http://{LOOPBACK_HOST}:{port}/portal/api"
        )
        (portal,) = _REAL_PORTAL_RUNS(["ERR1"])["ERR1"]
        md5_skipped = ingest_module._stage_run_reads(
            "ERR1", "http", tmp_path / "ERR1.parquet", tmp_path / "tmp", 1, 1
        )

    assert (portal.fastq_files, portal.unchecked_fastqs) == (3, unchecked)
    assert md5_skipped is (unchecked > 0)


def test_miint_checks_r1_when_only_the_third_files_digest_is_empty(monkeypatch, tmp_path):
    """The control for the `third-file-empty` case above: a wrong `_1` digest beside an
    empty third one fails the read, so miint did check it."""
    files = _three_file_paired_run()
    digests = _all_md5s(files)
    with _portal_stand_in("PAIRED", files, ["", "0" * 32, digests[2]]) as port:
        monkeypatch.setenv(
            MIINT_ENA_PORTAL_URL_BASE_VAR, f"http://{LOOPBACK_HOST}:{port}/portal/api"
        )
        with pytest.raises(duckdb.IOException, match="md5 mismatch"):
            ingest_module._stage_run_reads(
                "ERR1", "http", tmp_path / "ERR1.parquet", tmp_path / "tmp", 1, 1
            )


def test_another_runs_md5_skip_does_not_count(monkeypatch):
    """ERR99 also pins the closing quote: a bare prefix match would take ERR990's
    warning. No other test reads ERR99, so this holds whether `miint_warnings()` is
    scoped to the database or the process."""
    with _portal_stand_in("SINGLE", _run_files("SINGLE"), [""]) as port:
        monkeypatch.setenv(
            MIINT_ENA_PORTAL_URL_BASE_VAR, f"http://{LOOPBACK_HOST}:{port}/portal/api"
        )
        with ingest_module.open_miint_conn() as conn:
            conn.execute(
                "SELECT count(*) FROM read_ena_sequences('ERR990', download_method => 'http')"
            ).fetchall()
            assert ingest_module._md5_skipped(conn, "ERR990") is True
            assert ingest_module._md5_skipped(conn, "ERR99") is False


# ---------------------------------------------------------------------------
# SRA integrity: spot and base counts against the ENA Portal
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("portal", "spots", "paired", "bases", "check"),
    [
        ((100, 30000), 100, 100, 30000, IntegrityCheck.PORTAL_COUNTS),
        ((100, 15000), 100, 0, 15000, IntegrityCheck.PORTAL_COUNTS),
        # read_count counting reads, not spots (see _check_portal_counts)
        ((200, 30000), 100, 100, 30000, IntegrityCheck.PORTAL_COUNTS),
        # the Portal has no reads for the run, so nothing to compare against
        ((0, 0), 100, 100, 30000, IntegrityCheck.SRA_CHECKSUMS),
        ((None, None), 100, 100, 30000, IntegrityCheck.SRA_CHECKSUMS),
        # a base_count of 0 or none is no base count: the read count is still compared
        # (SRR18371024: read_count 907,765, base_count 0)
        ((100, 0), 100, 100, 30000, IntegrityCheck.PORTAL_COUNTS),
        ((100, None), 100, 100, 30000, IntegrityCheck.PORTAL_COUNTS),
    ],
    ids=[
        "paired",
        "single",
        "reads-not-spots",
        "portal-zero",
        "portal-null",
        "bases-zero",
        "bases-null",
    ],
)
def test_sra_counts_that_agree_with_the_portal_pass(portal, spots, paired, bases, check):
    compared = ingest_module._check_portal_counts(
        DownloadSource.SRA, "SRR001", portal, spots, paired, bases
    )
    assert compared is (check == IntegrityCheck.PORTAL_COUNTS)


@pytest.mark.parametrize(
    ("portal", "spots", "paired", "bases"),
    [
        ((101, 30000), 100, 100, 30000),
        ((100, 29999), 100, 100, 30000),
        # twice the spots is a read count only when the spots are pairs
        ((200, 15000), 100, 0, 15000),
        # with no base count, the read count alone still has to agree
        ((101, 0), 100, 100, 30000),
        ((101, None), 100, 100, 30000),
    ],
    ids=["spots", "bases", "reads-not-spots-on-single", "bases-zero", "bases-null"],
)
def test_sra_counts_that_disagree_with_the_portal_refuse_the_source(portal, spots, paired, bases):
    """A disagreement means SRA's object is not the run the Portal describes; the run
    is then fetched from the next source, and the refusal says both numbers."""
    with pytest.raises(ingest_module._SourceRefused) as exc:
        ingest_module._check_portal_counts(
            DownloadSource.SRA, "SRR001", portal, spots, paired, bases
        )
    assert "SRR001" in str(exc.value)
    assert str(portal[0]) in str(exc.value) and str(spots) in str(exc.value)


_LIVE = pytest.mark.skipif(
    os.environ.get(LIVE_OPT_IN) != "1",
    reason=f"hits live SRA and ENA + real miint; opt in with {LIVE_OPT_IN}=1",
)


@_LIVE
@pytest.mark.parametrize(
    ("run", "counts"),
    [("SRR32306058", (502353, 502353, 151710606)), ("SRR32306112", (160732, 0, 125963445))],
    ids=["paired-illumina", "ont"],
)
def test_reads_an_ncbi_run_ena_lacks_from_sra_live(tmp_path, run, counts):
    """Two runs of PRJNA1222153 that ENA lists with no reads and no `fastq_ftp` are read
    from their SRA objects through the unmocked seams. The Portal has no counts for
    them, so only miint's SRA checksums apply. The expected spots, spots with mates
    and bases are NCBI's own, from SRA RunInfo
    (`trace.ncbi.nlm.nih.gov/Traces/sra-db-be/runinfo?acc=<run>`, 2026-11-30)."""
    intermediate = tmp_path / "sra.parquet"
    staged = ingest_module._stage_run_reads_sra(
        run, intermediate, tmp_path / "tmp", ingest_module._DUCKDB_MEMORY_GB, 2
    )
    assert staged == counts
    (portal,) = ingest_module._portal_runs([run])[run]
    portal = portal[:2]
    assert not ingest_module._check_portal_counts(DownloadSource.SRA, run, portal, *staged)
    with duckdb.connect(":memory:") as conn:
        assert conn.execute(
            f"SELECT min(read_id) FROM read_parquet('{intermediate}')"
        ).fetchone() == (f"{run}.1",)


@_LIVE
@pytest.mark.parametrize(
    "run",
    ["SRR32306456", "SRR32306109", "SRR18979563", "SRR14651869", "DRR274142"],
    ids=["paired-illumina", "ont", "paired-3-unpaired", "paired-mostly-unpaired", "ddbj-paired"],
)
def test_sra_and_ena_store_the_same_reads_live(fake_mint, tmp_path, run):
    """Byte-level parity through the unmocked step: a run stored from its SRA object
    holds the same rows as from ENA's FASTQs, read id, sequence and quality of both
    mates, under the same `sequence_idx`. A paired Illumina run (19,605 spots) and a
    Nanopore run (77,927 reads, about 100 MB of FASTQ at ENA), both of PRJNA1222153, and
    three paired runs with unpaired spots, which neither source stores: SRR18979563 (3
    of 7,770), SRR14651869 (33,449 of 47,970) and DRR274142 (233 of 42,008). Slow where
    ENA's file server is: the Nanopore FASTQ took 19 minutes on 2026-11-30."""
    stored = []
    for source in ("sra", "ena"):
        (tmp_path / source).mkdir()
        inputs = _inputs(tmp_path / source, [(10, run)], sources=source)
        outputs = _run(inputs, tmp_path / source / "ws")
        assert _outcomes_by_run(outputs)[run]["reads_source"] == source
        stored.append(str(compute_reads_staging_path(inputs.reads_staging_root, 10)))
    with duckdb.connect(":memory:") as conn:
        (differing,) = conn.execute(
            "SELECT count(*) FROM read_parquet(?) s FULL JOIN read_parquet(?) e"
            " USING (sequence_idx)"
            " WHERE (s.read_id, s.sequence1, s.qual1, s.sequence2, s.qual2)"
            " IS DISTINCT FROM (e.read_id, e.sequence1, e.qual1, e.sequence2, e.qual2)",
            stored,
        ).fetchone()
    assert differing == 0
    assert fake_mint[0] == fake_mint[1]


@_LIVE
def test_an_err_run_ncbi_holds_unpaired_is_stored_from_ena_live(fake_mint, tmp_path):
    """ERR10360961: NCBI's object holds all 12,924 reads as unpaired spots; ENA's FASTQs
    pair 3,652 of them."""
    inputs = _inputs(tmp_path, [(10, "ERR10360961")], sources="sra,ena")

    outputs = _run(inputs, tmp_path / "ws")

    assert _outcomes_by_run(outputs)["ERR10360961"]["reads_source"] == "ena"
    assert fake_mint == [(10, 3652)]


@_LIVE
def test_a_prjna_pool_lands_from_sra_by_default_live(fake_mint, tmp_path):
    """Two PRJNA1222153 runs through the unmocked step with the default order: both
    come from SRA, one whose counts match the Portal's and one ENA has no reads for."""
    inputs = _inputs(tmp_path, [(10, "SRR32306456"), (11, "SRR32306058")])
    inputs = inputs.model_copy(update={"download_source": DEFAULT_DOWNLOAD_SOURCES})

    outputs = _run(inputs, tmp_path / "ws")

    assert sorted(fake_mint) == [(10, 19605), (11, 502353)]
    by_run = _outcomes_by_run(outputs)
    assert {
        acc: (o["reads_source"], o["download_integrity_check"]) for acc, o in by_run.items()
    } == {
        "SRR32306456": ("sra", "portal_counts"),
        "SRR32306058": ("sra", "sra_checksums"),
    }

"""Fakes for `ingest_ena_reads`' fetch seams, shared by the ENA e2e tests: a staged
ENA intermediate, an SRA with no object for any run, a Portal whose counts agree
with the faked rows, and the control plane's sequence-range read. Patched onto the
job module, or onto `sequence_range_retry`, by each test (`monkeypatch.setattr`)."""

from __future__ import annotations

from pathlib import Path

import duckdb


def write_intermediate(
    path: Path,
    rows: list[tuple[int, str, str, list[int] | None, str | None, list[int] | None]],
) -> None:
    """Write the `_stage_run_reads` intermediate shape `(sequence_index, read_id,
    sequence1, qual1, sequence2, qual2)` — the exact 6-column projection
    `_stage_run_reads` itself copies."""
    with duckdb.connect(":memory:") as conn:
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


def fake_stage_run_reads_factory(by_run: dict[str, list[tuple]]):
    """Build a `_stage_run_reads`-shaped fake keyed by run_accession; each entry
    is the run's rows."""

    def _fake(
        run_accession,
        download_method,
        intermediate_path,
        duckdb_tmp,
        memory_gb,
        threads,
    ):
        rows = by_run[run_accession]
        write_intermediate(intermediate_path, rows)
        return False

    return _fake


def no_sra_object(run_accession, *args):
    """A `_stage_run_reads_sra` fake for a run SRA has no object for, so each run falls
    back to the faked ENA seam, as an ERR run absent from NCBI's bucket would."""
    raise duckdb.IOException(
        f"IO Error: read_ncbi_sra_sequences: {run_accession}: HTTP HEAD error (HTTP 404 Not Found)"
    )


def portal_from(by_run: dict[str, list[tuple]]):
    """A `_portal_runs` fake whose `(read_count, base_count)` agree with each run's
    faked rows, so the step's count check passes without reaching the ENA Portal; a run
    it does not know gets no counts."""
    from qiita_compute_orchestrator.jobs.ingest_ena_reads import _PortalRun

    def _portal_runs(run_accessions):
        records = {}
        for run in run_accessions:
            rows = by_run.get(run)
            records[run] = [
                _PortalRun(None, None, "SINGLE", 0, 0)
                if rows is None
                else _PortalRun(
                    len(rows), sum(len(r[2]) + len(r[4] or "") for r in rows), "SINGLE", 0, 0
                )
            ]
        return records

    return _portal_runs


def local_get_sequence_range(postgres_pool):
    """A `get_sequence_range` fake that reads, from the test's database, the row the
    control plane's GET route reads (`fetch_sequence_range_by_prep_sample_idx`), as
    the tests' `_local_mint` runs the control plane's mint SQL in-process. The job
    reads a run's range before fetching it, so with no control plane listening, the
    real client fails every run as `control_plane_unreachable`."""
    from qiita_compute_orchestrator.sequence_range import MintedSequenceRange
    from qiita_control_plane.repositories.sequence_range import (
        fetch_sequence_range_by_prep_sample_idx,
    )

    async def _get(*, http, prep_sample_idx):
        row = await fetch_sequence_range_by_prep_sample_idx(postgres_pool, prep_sample_idx)
        if row is None:
            return None
        return MintedSequenceRange(
            prep_sample_idx=row["prep_sample_idx"],
            sequence_idx_start=row["sequence_idx_start"],
            sequence_idx_stop=row["sequence_idx_stop"],
            minted_by_work_ticket_idx=row["minted_by_work_ticket_idx"],
            minted_by_work_ticket_state=row["minted_by_work_ticket_state"],
        )

    return _get

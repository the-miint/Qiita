"""Fakes for `ingest_ena_reads`' fetch seams, shared by the ENA e2e tests: a staged
ENA intermediate, an SRA with no object for any run, and a Portal whose counts agree
with the faked rows. Patched onto the job module by each test (`monkeypatch.setattr`)."""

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
        return len(rows)

    return _fake


def no_sra_object(run_accession, *args):
    """A `_stage_run_reads_sra` fake for a run SRA has no object for, so each run falls
    back to the faked ENA seam, as an ERR run absent from NCBI's bucket would."""
    raise duckdb.IOException(
        f"IO Error: read_sra: {run_accession}: HTTP HEAD error (HTTP 404 Not Found)"
    )


def portal_from(by_run: dict[str, list[tuple]]):
    """A `_portal_counts` fake whose `(read_count, base_count)` agree with each run's
    faked rows, so the step's count check passes without reaching the ENA Portal; a run
    it does not know gets no counts."""

    def _portal_counts(run_accession):
        rows = by_run.get(run_accession)
        if rows is None:
            return None, None
        return len(rows), sum(len(r[2]) + len(r[4] or "") for r in rows)

    return _portal_counts

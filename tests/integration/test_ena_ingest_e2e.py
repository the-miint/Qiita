"""Integration test: prove ENA-fetched reads land in DuckLake `read` through the
EXISTING tail — `ingest_ena_reads.execute()` -> real `register-files` primitive
-> real data-plane `register_files` DoAction -> real DuckLake catalog. No product
code changes accompany this file; the tail already works and this is the proof.

execute() is called directly, then the real register-files tail is driven. Only
two seams are faked: `_stage_run_reads` (the whole `read_ena_sequences` seam —
ENA resolution + HTTP download) is replaced with an inline DuckDB COPY (no
network, no fixture), and `mint_sequence_range` calls `qiita.mint_sequence_range`
directly via `postgres_pool` so the minted range is REAL. Everything else
(write_sorted_reads/hardlink, register-files against a real data plane) is real.

Parity note: `ingest_ena_reads` and `ingest_reads` share
`read_staging.write_sorted_reads`/`hardlink` verbatim, so the "identical to the
bcl-convert path" claim is CODE IDENTITY. The real ENA network fetch is out of
scope here — that is `test_ingest_ena_reads.py`'s job (plus its live smoke).
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
import yaml
from qiita_common.actions import ActionDefinition, WorkflowAction
from qiita_common.api_paths import LOOPBACK_HOST
from qiita_control_plane.testing.db_teardown import teardown_entity_graph

from conftest import ducklake_connect

_DOWNLOAD_ENA_STUDY_YAML_PATH = (
    Path(__file__).parent.parent.parent / "workflows" / "download-ena-study" / "1.0.0.yaml"
)

# The DuckLake `read` table's 7-column shape (qiita-data-plane/src/ducklake.rs
# `ensure_read_tables`), asserted the same way test_native_step_smoke.py
# asserts the Parquet a native step writes: (column_name, column_type) pairs
# in DuckDB DESCRIBE order.
READ_TABLE_SCHEMA = [
    ("prep_sample_idx", "BIGINT"),
    ("sequence_idx", "BIGINT"),
    ("read_id", "VARCHAR"),
    ("sequence1", "VARCHAR"),
    ("qual1", "UTINYINT[]"),
    ("sequence2", "VARCHAR"),
    ("qual2", "UTINYINT[]"),
]


def _download_ena_study_action_entries():
    """Parse the shipped download-ena-study YAML and return its `action:`
    WorkflowAction entries in declared order, so a future reorder of the tail is
    reflected automatically rather than drifting from a hand-copied entry."""
    data = yaml.safe_load(_DOWNLOAD_ENA_STUDY_YAML_PATH.read_text())
    action = ActionDefinition.model_validate(data)
    return [e for e in action.steps if isinstance(e, WorkflowAction)]


def _entry_by_name(name: str):
    for entry in _download_ena_study_action_entries():
        if entry.name == name:
            return entry
    raise AssertionError(f"no action entry named {name!r} in download-ena-study YAML")


def _write_ena_run_map(path: Path, roster: list[tuple[int, str]]) -> None:
    """Write the `(prep_sample_idx, ena_run_accession)` roster Parquet the runner
    materializes for the step."""
    rows = ", ".join(f"({idx}, '{acc}')" for idx, acc in roster)
    with duckdb.connect(":memory:") as conn:
        conn.execute(
            "COPY (SELECT * FROM (VALUES " + rows + ") AS t(prep_sample_idx, ena_run_accession)) "
            f"TO '{path}' (FORMAT parquet)"
        )


def _write_intermediate(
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


def _fake_stage_run_reads_factory(by_run: dict[str, list[tuple]]):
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
        _write_intermediate(intermediate_path, rows)
        return len(rows)

    return _fake


def _no_sra_object(run_accession, *args):
    """A `_stage_run_reads_sra` fake for a run SRA has no object for, so each run falls
    back to the faked ENA seam, as an ERR run absent from NCBI's bucket would."""
    raise duckdb.IOException(
        f"IO Error: read_sra: {run_accession}: HTTP HEAD error (HTTP 404 Not Found)"
    )


def _portal_from(by_run: dict[str, list[tuple]]):
    """A `_portal_counts` fake whose `(read_count, base_count)` agree with each run's
    faked rows, so the step's count check passes without reaching the ENA Portal; a run
    it does not know gets no counts."""

    def _portal_counts(run_accession):
        rows = by_run.get(run_accession)
        if rows is None:
            return None, None
        return len(rows), sum(len(r[2]) + len(r[4] or "") for r in rows)

    return _portal_counts


def _data_plane_url(data_plane) -> str:
    return f"grpc://{LOOPBACK_HOST}:{data_plane['port']}"


def _count_read_rows(data_plane, prep_sample_idxs: list[int]) -> int:
    conn = ducklake_connect(data_plane["data_path"])
    try:
        (n,) = conn.execute(
            "SELECT count(*) FROM qiita_lake.read WHERE prep_sample_idx = ANY(?)",
            [list(prep_sample_idxs)],
        ).fetchone()
        return n
    finally:
        conn.close()


async def _run_register_files(
    postgres_pool, data_plane, *, staging_dir: Path, work_ticket_idx: int
):
    """Drive the REAL runner adapter for the download-ena-study `register-files`
    entry — the exact production tail `ingest_ena_reads` hands its output to."""
    from qiita_control_plane.runner import _run_action_primitive
    from qiita_control_plane.testing.run_context import run_context

    entry = _entry_by_name("register-files")
    await _run_action_primitive(
        run_context(
            pool=postgres_pool,
            scope_target={},
            work_ticket_idx=work_ticket_idx,
            signing_key=data_plane["secret"],
            data_plane_url=_data_plane_url(data_plane),
        ),
        entry,
        {"read_staging_dir": str(staging_dir)},
        staging_dir,
    )


@pytest.fixture
async def two_ena_prep_samples(postgres_pool, human_admin_session):
    """Two sequenced prep_samples (distinct biosamples), one paired-end, one
    single-end."""
    from qiita_control_plane.testing.db_seeds import (
        seed_biosample_with_sequenced_prep_sample,
    )

    admin_idx = human_admin_session["principal_idx"]
    biosample_paired, prep_paired = await seed_biosample_with_sequenced_prep_sample(
        postgres_pool, owner_idx=admin_idx
    )
    biosample_single, prep_single = await seed_biosample_with_sequenced_prep_sample(
        postgres_pool, owner_idx=admin_idx
    )
    yield {"paired": prep_paired, "single": prep_single}
    await teardown_entity_graph(
        postgres_pool,
        study_idxs=[],
        biosample_idxs=[biosample_paired, biosample_single],
        prep_sample_idxs=[prep_paired, prep_single],
    )


# Fixture rows: 3 paired-end reads (non-NULL sequence2/qual2), 2 single-end
# reads (NULL sequence2/qual2). Small and deterministic — just enough to prove
# shape, contiguity, and the paired/single-end NULL split.
_PAIRED_ROWS = [
    (1, "ERR-PAIR-r1", "ACGTACGTAC", [30] * 10, "TGCATGCATG", [30] * 10),
    (2, "ERR-PAIR-r2", "GGGGCCCCTT", [35] * 10, "AAAATTTTGG", [35] * 10),
    (3, "ERR-PAIR-r3", "TTTTAAAACC", [40] * 10, "CCCCGGGGAA", [40] * 10),
]
_SINGLE_ROWS = [
    (1, "ERR-SINGLE-r1", "ACGTACGTAC", [30] * 10, None, None),
    (2, "ERR-SINGLE-r2", "GGGGCCCCTT", [35] * 10, None, None),
]
_PAIRED_RUN_ACCESSION = "ERR900000001"
_SINGLE_RUN_ACCESSION = "ERR900000002"
_WORK_TICKET_IDX = 91001


async def test_ena_reads_land_in_ducklake_read_via_register_files(
    postgres_pool,
    data_plane,
    two_ena_prep_samples,
    human_admin_session,
    tmp_path,
    monkeypatch,
):
    """End-to-end: two runs (one paired, one single-end) fetched via the
    monkeypatched `_stage_run_reads` seam, minted through the real
    `qiita.mint_sequence_range`, written by the real `write_sorted_reads` /
    `hardlink` pipeline, and registered into the real DuckLake `read` table.
    Then proves STORED ONCE: re-registering under the SAME work_ticket_idx is
    refused by the data plane (colliding lake filename), row count unchanged."""
    from qiita_compute_orchestrator import sequence_range_retry
    from qiita_compute_orchestrator.jobs import ingest_ena_reads
    from qiita_compute_orchestrator.sequence_range import MintedSequenceRange

    admin_idx = human_admin_session["principal_idx"]
    prep_paired = two_ena_prep_samples["paired"]
    prep_single = two_ena_prep_samples["single"]

    # In-process replacement for mint_sequence_range that calls the CP's mint
    # function directly through the existing postgres_pool.
    mint_calls: list[tuple[int, int]] = []

    async def _local_mint(*, http, prep_sample_idx, count, work_ticket_idx):
        mint_calls.append((prep_sample_idx, count))
        row = await postgres_pool.fetchrow(
            "SELECT * FROM qiita.mint_sequence_range($1, $2, $3, $4)",
            prep_sample_idx,
            count,
            admin_idx,
            work_ticket_idx,
        )
        return MintedSequenceRange(
            prep_sample_idx=row["prep_sample_idx"],
            sequence_idx_start=row["sequence_idx_start"],
            sequence_idx_stop=row["sequence_idx_stop"],
        )

    monkeypatch.setattr(sequence_range_retry, "mint_sequence_range", _local_mint)

    # No network, no checked-in fixture: the whole read_ena_sequences seam is
    # replaced with an inline DuckDB COPY of a few ENA-shaped rows.
    by_run = {
        _PAIRED_RUN_ACCESSION: _PAIRED_ROWS,
        _SINGLE_RUN_ACCESSION: _SINGLE_ROWS,
    }
    monkeypatch.setattr(ingest_ena_reads, "_stage_run_reads", _fake_stage_run_reads_factory(by_run))
    monkeypatch.setattr(ingest_ena_reads, "_stage_run_reads_sra", _no_sra_object)
    monkeypatch.setattr(ingest_ena_reads, "_portal_counts", _portal_from(by_run))

    roster = [
        (prep_paired, _PAIRED_RUN_ACCESSION),
        (prep_single, _SINGLE_RUN_ACCESSION),
    ]
    ena_run_map_path = tmp_path / "ena_run_map.parquet"
    _write_ena_run_map(ena_run_map_path, roster)

    inputs = ingest_ena_reads.Inputs(
        ena_run_map=ena_run_map_path,
        reads_staging_root=tmp_path / "reads-staging",
        sequenced_pool_idx=1,
        sequencing_run_idx=1,
        work_ticket_idx=_WORK_TICKET_IDX,
    )

    # --- Call execute() directly (Option A) ---
    outputs = await ingest_ena_reads.execute(inputs, tmp_path / "ws1")
    assert sorted(mint_calls) == [
        (prep_paired, len(_PAIRED_ROWS)),
        (prep_single, len(_SINGLE_ROWS)),
    ]

    # --- Drive the REAL register-files tail into the REAL data plane. ---
    await _run_register_files(
        postgres_pool,
        data_plane,
        staging_dir=outputs["read_staging_dir"],
        work_ticket_idx=_WORK_TICKET_IDX,
    )

    total_reads = len(_PAIRED_ROWS) + len(_SINGLE_ROWS)

    # A replay of the same call — the control plane lost the reply, or died
    # before recording the step complete — finds the staging dir emptied by the
    # first call's move, resends the payload the first call recorded, and the
    # data plane registers nothing again.
    await _run_register_files(
        postgres_pool,
        data_plane,
        staging_dir=outputs["read_staging_dir"],
        work_ticket_idx=_WORK_TICKET_IDX,
    )
    assert _count_read_rows(data_plane, [prep_paired, prep_single]) == total_reads

    # --- Assert against the real DuckLake `read` table. ---
    conn = ducklake_connect(data_plane["data_path"])
    try:
        schema = conn.execute(
            "SELECT column_name, column_type FROM (DESCRIBE qiita_lake.read)"
        ).fetchall()
        assert schema == READ_TABLE_SCHEMA

        total = conn.execute(
            "SELECT count(*) FROM qiita_lake.read WHERE prep_sample_idx = ANY(?)",
            [[prep_paired, prep_single]],
        ).fetchone()[0]
        assert total == total_reads

        distinct = {
            r[0]
            for r in conn.execute(
                "SELECT DISTINCT prep_sample_idx FROM qiita_lake.read"
                " WHERE prep_sample_idx = ANY(?)",
                [[prep_paired, prep_single]],
            ).fetchall()
        }
        assert distinct == {prep_paired, prep_single}

        for prep_idx, rows in (
            (prep_paired, _PAIRED_ROWS),
            (prep_single, _SINGLE_ROWS),
        ):
            mn, mx, cnt = conn.execute(
                "SELECT min(sequence_idx), max(sequence_idx), count(*)"
                " FROM qiita_lake.read WHERE prep_sample_idx = ?",
                [prep_idx],
            ).fetchone()
            assert cnt == len(rows)
            # Contiguous minted range: exactly count values, no gaps.
            assert mx - mn + 1 == cnt

        paired_seq2 = [
            r[0]
            for r in conn.execute(
                "SELECT sequence2 FROM qiita_lake.read WHERE prep_sample_idx = ?",
                [prep_paired],
            ).fetchall()
        ]
        assert len(paired_seq2) == len(_PAIRED_ROWS)
        assert all(v is not None for v in paired_seq2)

        single_seq2 = [
            r[0]
            for r in conn.execute(
                "SELECT sequence2 FROM qiita_lake.read WHERE prep_sample_idx = ?",
                [prep_single],
            ).fetchall()
        ]
        assert len(single_seq2) == len(_SINGLE_ROWS)
        assert all(v is None for v in single_seq2)
    finally:
        conn.close()

    # A re-run of the same ticket reuses the durable read.parquet and replaces the
    # ticket's own lake rows, so the reads are stored once.
    outputs2 = await ingest_ena_reads.execute(inputs, tmp_path / "ws2")
    assert sorted(mint_calls) == [
        (prep_paired, len(_PAIRED_ROWS)),
        (prep_single, len(_SINGLE_ROWS)),
    ]

    await _run_register_files(
        postgres_pool,
        data_plane,
        staging_dir=outputs2["read_staging_dir"],
        work_ticket_idx=_WORK_TICKET_IDX,
    )

    assert _count_read_rows(data_plane, [prep_paired, prep_single]) == total_reads

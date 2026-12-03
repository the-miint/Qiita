"""End-to-end: flag contaminated contigs on a host reference, derive a host reference
without them, and check that host filtering stops removing what they matched.

The source is loaded the production way (`qiita reference load --host`'s entry point
over the ASGI control plane, a live data plane, LocalBackend and the real rype
build): three human contigs plus two that carry Epstein-Barr virus, a `chrEBV` and an
HG02738 contig, which overlap. The two are flagged through the route and
`qiita reference derive-host`'s entry point runs host-reference-derive. A read drawn
from EBV is host under the source's rype index and not under the derived one; a read
from a kept contig is host under both.

The two derive jobs reach the data plane with the data plane's secret
(`signed_stream_opener`) rather than a ticket from the control plane.
"""

from __future__ import annotations

import json
import random
import uuid
from pathlib import Path

import duckdb
import pyarrow.flight as flight
import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    LOOPBACK_HOST,
    URL_REFERENCE_BY_IDX,
    URL_REFERENCE_HOST_CONTIG_FLAG,
)
from qiita_common.models import (
    HOST_FILTER_INDEX_TYPE_MINIMAP2,
    HOST_FILTER_INDEX_TYPE_RYPE,
    ReferenceStatus,
    WorkTicketState,
)
from qiita_common.taxonomy import TAXONOMY_SOURCE_TABLE

from _runner_helpers import LocalComputeBackendClient, signed_stream_opener
from conftest import ducklake_connect

_WORKFLOWS = Path(__file__).resolve().parents[2] / "workflows"

_HUMAN_LINEAGE = (
    "d__Eukaryota; p__Chordata; c__Mammalia; o__Primates; f__Hominidae; g__Homo; s__Homo sapiens"
)


def _random_dna(seed: int, length: int) -> str:
    return "".join(random.Random(seed).choices("ACGT", k=length))


_EBV = _random_dna(99, 8000)
_CONTIGS = {
    "chr1": _random_dna(1, 4000),
    "chr2": _random_dna(2, 4000),
    "HG00438#1#JAHBCB010000001.1": _random_dna(3, 4000),
    "chrEBV": _EBV[:5000],
    "HG02738#2#JBJXQK010000057.1": _EBV[3000:],
}
_FLAGGED = ["chrEBV", "HG02738#2#JBJXQK010000057.1"]
# One read from EBV's shared stretch and one from each contig's own stretch, so no
# single flag removes all three; and one from a kept contig.
_EBV_READS = {1: _EBV[3500:3650], 2: _EBV[500:650], 3: _EBV[7000:7150]}
_HUMAN_READ = {4: _CONTIGS["chr2"][1000:1150]}


@pytest.fixture
def source_files(tmp_path):
    fasta = tmp_path / "host.fasta"
    fasta.write_text("".join(f">{name}\n{seq}\n" for name, seq in _CONTIGS.items()))
    taxonomy = tmp_path / "taxonomy.parquet"
    with duckdb.connect() as conn:
        conn.execute("CREATE TABLE t (feature_id VARCHAR, taxonomy VARCHAR)")
        conn.executemany("INSERT INTO t VALUES (?, ?)", [(n, _HUMAN_LINEAGE) for n in _CONTIGS])
        conn.execute(f"COPY t TO '{taxonomy}' (FORMAT PARQUET)")
    return fasta, taxonomy


@pytest.fixture
async def synced_host_actions(postgres_pool, tmp_path):
    """host-reference-add and host-reference-derive at their on-disk versions, which
    the two CLI entry points submit."""
    from qiita_control_plane.actions import load_actions, sync_actions

    for action_id in ("host-reference-add", "host-reference-derive"):
        dest = tmp_path / "workflows" / action_id
        dest.mkdir(parents=True)
        (dest / "1.0.0.yaml").write_text((_WORKFLOWS / action_id / "1.0.0.yaml").read_text())
    actions = load_actions(tmp_path / "workflows")
    async with postgres_pool.acquire() as conn:
        await sync_actions(conn, actions)
    yield
    for a in actions:
        await postgres_pool.execute(
            "DELETE FROM qiita.work_ticket WHERE action_id = $1 AND action_version = $2",
            a.action_id,
            a.version,
        )
        await postgres_pool.execute(
            "DELETE FROM qiita.action WHERE action_id = $1 AND version = $2",
            a.action_id,
            a.version,
        )


@pytest.fixture
def flight_client(data_plane):
    client = flight.FlightClient(f"grpc://{LOOPBACK_HOST}:{data_plane['port']}")
    yield client
    client.close()


@pytest.fixture
async def cp_client(postgres_pool, signing_key, human_admin_session, data_plane):
    """The control plane over ASGI, dispatching work tickets to an in-process
    LocalBackend, with the system admin's token."""
    import asyncio

    from qiita_control_plane.config import Settings as CPSettings
    from qiita_control_plane.dispatch import build_dispatch_semaphore
    from qiita_control_plane.main import app as cp_app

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
    async with AsyncClient(
        transport=ASGITransport(app=cp_app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {human_admin_session['token']}"},
    ) as client:
        yield client
    pending = list(cp_app.state.running_dispatches)
    if pending:
        _, leftover = await asyncio.wait(pending, timeout=5)
        for task in leftover:
            task.cancel()


def _host_reads(index_path: str, reads: dict[int, str]) -> set[int]:
    """The reads host_filter's rype stage calls host against `index_path`."""
    from qiita_compute_orchestrator.jobs.host_filter import _RYPE_THRESHOLD, _run_rype_classify
    from qiita_compute_orchestrator.miint import open_miint_conn

    with open_miint_conn() as conn:
        conn.execute("CREATE TABLE q (read_id BIGINT, sequence1 VARCHAR)")
        conn.executemany("INSERT INTO q VALUES (?, ?)", list(reads.items()))
        conn.execute("CREATE TABLE hits (sequence_idx BIGINT)")
        _run_rype_classify(conn, Path(index_path), "q", "hits", threshold=_RYPE_THRESHOLD)
        return {r[0] for r in conn.execute("SELECT sequence_idx FROM hits").fetchall()}


async def _indexes(pool, reference_idx: int) -> dict[str, tuple[str, dict]]:
    """index_type -> (fs_path, params) of the reference's host indexes."""
    rows = await pool.fetch(
        "SELECT index_type, fs_path, params FROM qiita.reference_index WHERE reference_idx = $1",
        reference_idx,
    )
    return {r["index_type"]: (r["fs_path"], json.loads(r["params"])) for r in rows}


def _lake(data_plane, sql: str, params: list) -> list[tuple]:
    conn = ducklake_connect(data_plane["data_path"])
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def _chunk_counts(data_plane, reference_idx: int) -> list[tuple]:
    return _lake(
        data_plane,
        "SELECT feature_idx, count(*) FROM qiita_lake.reference_sequence_chunks"
        " SEMI JOIN (FROM qiita_lake.reference_membership WHERE reference_idx = ?)"
        " USING (feature_idx) GROUP BY 1 ORDER BY 1",
        [reference_idx],
    )


async def test_a_derived_host_reference_stops_masking_its_flagged_contigs(
    postgres_pool,
    data_plane,
    synced_host_actions,
    source_files,
    flight_client,
    cp_client,
    human_admin_session,
    monkeypatch,
    tmp_path,
):
    from qiita_compute_orchestrator.jobs import reference_derive, reference_derive_chunks
    from qiita_control_plane.cli._reference_derivation import do_host_reference_derive
    from qiita_control_plane.cli.reference_load import do_reference_load

    monkeypatch.setenv("PATH_DERIVED", str(tmp_path / "derived"))
    monkeypatch.setattr(
        reference_derive,
        "open_reference_taxonomy_stream",
        signed_stream_opener(data_plane, TAXONOMY_SOURCE_TABLE, "reference_taxonomy"),
    )
    monkeypatch.setattr(
        reference_derive_chunks,
        "open_reference_chunk_stream",
        signed_stream_opener(data_plane, "reference_sequence_chunks", "reference_chunks"),
    )
    token = human_admin_session["token"]
    fasta, taxonomy = source_files
    created: list[int] = []
    try:
        loaded = await do_reference_load(
            http=cp_client,
            token=token,
            flight_client=flight_client,
            fasta_path=fasta,
            taxonomy_path=taxonomy,
            name=f"derive-e2e-{uuid.uuid4()}",
            version="1.0",
            host=True,
            # Not the builder's default, so the derived index can show it carried over.
            rype_w=25,
            poll_interval_seconds=0.1,
            timeout_seconds=300,
        )
        source = loaded["reference_idx"]
        created.append(source)
        assert loaded["work_ticket"]["state"] == WorkTicketState.COMPLETED, loaded["work_ticket"]
        source_indexes = await _indexes(postgres_pool, source)
        assert set(source_indexes) == {HOST_FILTER_INDEX_TYPE_RYPE, HOST_FILTER_INDEX_TYPE_MINIMAP2}
        assert _host_reads(
            source_indexes[HOST_FILTER_INDEX_TYPE_RYPE][0], _EBV_READS | _HUMAN_READ
        ) == {1, 2, 3, 4}
        chunks_before = _chunk_counts(data_plane, source)

        flagged = await cp_client.post(
            URL_REFERENCE_HOST_CONTIG_FLAG.format(reference_idx=source),
            json={"accessions": _FLAGGED, "reason": "Epstein-Barr virus contamination"},
        )
        assert flagged.status_code == 201, flagged.text

        derived = await do_host_reference_derive(
            http=cp_client,
            token=token,
            source_reference_idx=source,
            name=f"derive-e2e-{uuid.uuid4()}",
            version="1.1",
            poll_interval_seconds=0.1,
            timeout_seconds=300,
        )
        target = derived["reference_idx"]
        created.append(target)
        assert derived["work_ticket"]["state"] == WorkTicketState.COMPLETED, derived["work_ticket"]
        assert derived["action_context"] == {
            "source_reference_idx": source,
            "build_rype": True,
            "build_minimap2": True,
            "rype_w": 25,
            "minimap2_preset": source_indexes[HOST_FILTER_INDEX_TYPE_MINIMAP2][1]["preset"],
        }

        reference = await postgres_pool.fetchrow(
            "SELECT status, is_host FROM qiita.reference WHERE reference_idx = $1", target
        )
        assert (reference["status"], reference["is_host"]) == (ReferenceStatus.ACTIVE, True)
        derived_indexes = await _indexes(postgres_pool, target)
        assert set(derived_indexes) == {
            HOST_FILTER_INDEX_TYPE_RYPE,
            HOST_FILTER_INDEX_TYPE_MINIMAP2,
        }
        # The bucket is named after each reference; the build settings carry over.
        assert {k: derived_indexes[HOST_FILTER_INDEX_TYPE_RYPE][1][k] for k in ("k", "w")} == {
            k: source_indexes[HOST_FILTER_INDEX_TYPE_RYPE][1][k] for k in ("k", "w")
        }
        assert derived_indexes[HOST_FILTER_INDEX_TYPE_MINIMAP2][1]["num_subjects"] == 3

        # The acceptance check: EBV is no longer host; the human contig still is.
        assert _host_reads(
            derived_indexes[HOST_FILTER_INDEX_TYPE_RYPE][0], _EBV_READS | _HUMAN_READ
        ) == {4}

        kept = [
            r["feature_idx"]
            for r in await postgres_pool.fetch(
                "SELECT feature_idx FROM qiita.reference_membership WHERE reference_idx = $1"
                " AND accession <> ALL($2::text[]) ORDER BY 1",
                source,
                _FLAGGED,
            )
        ]
        assert len(kept) == 3
        assert [
            r["feature_idx"]
            for r in await postgres_pool.fetch(
                "SELECT feature_idx FROM qiita.reference_membership WHERE reference_idx = $1"
                " ORDER BY 1",
                target,
            )
        ] == kept
        assert [
            f
            for (f,) in _lake(
                data_plane,
                "SELECT feature_idx FROM qiita_lake.reference_membership WHERE reference_idx = ?"
                " ORDER BY 1",
                [target],
            )
        ] == kept
        assert _lake(
            data_plane,
            "SELECT feature_idx, genus, species FROM qiita_lake.reference_taxonomy"
            " WHERE reference_idx = ? ORDER BY 1",
            [target],
        ) == [(f, "Homo", "Homo sapiens") for f in kept]
        # Nothing was registered into the chunks table: the source's rows are the
        # derived reference's too, unduplicated.
        assert _chunk_counts(data_plane, source) == chunks_before
    finally:
        # The derived reference first: a reference something was derived from is
        # refused deletion, even with force (which covers the completed tickets).
        # No orchestrator purge: the indexes are under tmp_path.
        from qiita_control_plane.main import app as cp_app

        monkeypatch.setattr(cp_app.state, "compute_backend_client", None)
        for reference_idx in reversed(created):
            resp = await cp_client.delete(
                URL_REFERENCE_BY_IDX.format(reference_idx=reference_idx), params={"force": "true"}
            )
            assert resp.status_code == 200, resp.text

"""End-to-end: flag contaminated contigs on a host reference, derive a host reference
without them, and check that host filtering stops removing what they matched.

The source is loaded the production way (`qiita reference load --host`'s entry point
over the ASGI control plane, a live data plane, LocalBackend and the real rype
build): three human contigs plus two that carry Epstein-Barr virus, a `chrEBV` that
is all EBV and an HG02738 contig that is host sequence around an EBV stretch. The two
are flagged by sequence, the way the runbook flags a reference loaded before
accessions were stored (`qiita-admin reference host-contig-flag add --sequence-file
--mask-bed`'s own hashing and BED parse): `chrEBV` whole, to be left out, and HG02738
over its EBV stretch, to be masked. The curator's FASTA holds HG02738 reverse
complemented, so the BED's coordinates are on the other strand from the stored bytes.
`qiita reference derive-host`'s entry point then runs host-reference-derive.

A read drawn from EBV is host under the source's rype index and not under the
derived one; a read from a kept contig, or from either host flank of the masked one,
is host under both.

The derive jobs reach the data plane with the data plane's secret
(`signed_stream_opener`) rather than a ticket from the control plane.
"""

from __future__ import annotations

import argparse
import json
import random
import uuid
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest
from qiita_common.api_paths import (
    URL_REFERENCE_BY_IDX,
    URL_REFERENCE_HOST_CONTIG_FLAG,
)
from qiita_common.chunking import reassemble_chunks_expr
from qiita_common.models import (
    HOST_FILTER_INDEX_TYPE_MINIMAP2,
    HOST_FILTER_INDEX_TYPE_RYPE,
    ReferenceStatus,
    WorkTicketState,
)
from qiita_common.taxonomy import TAXONOMY_SOURCE_TABLE

from _runner_helpers import signed_stream_opener
from conftest import ducklake_connect

_WORKFLOWS = Path(__file__).resolve().parents[2] / "workflows"

_HUMAN_LINEAGE = (
    "d__Eukaryota; p__Chordata; c__Mammalia; o__Primates; f__Hominidae; g__Homo; s__Homo sapiens"
)


def _random_dna(seed: int, length: int) -> str:
    return "".join(random.Random(seed).choices("ACGT", k=length))


def _revcomp(seq: str) -> str:
    from qiita_compute_orchestrator.miint import open_miint_conn

    with open_miint_conn() as conn:
        return conn.execute("SELECT sequence_dna_reverse_complement(?)", [seq]).fetchone()[0]


_EBV = _random_dna(99, 8000)
_MASKED_NAME = "HG02738#2#JBJXQK010000057.1"
# Uneven flanks, so the interval reversed onto the other strand lands elsewhere.
_LEFT, _RIGHT = _random_dna(5, 1500), _random_dna(6, 2500)
_EBV_START, _EBV_STOP = len(_LEFT), len(_LEFT) + 5000
_CONTIGS = {
    "chr1": _random_dna(1, 4000),
    "chr2": _random_dna(2, 4000),
    "HG00438#1#JAHBCB010000001.1": _random_dna(3, 4000),
    "chrEBV": _EBV[:5000],
    _MASKED_NAME: _LEFT + _EBV[3000:] + _RIGHT,
}
_MASKED_LENGTH = len(_CONTIGS[_MASKED_NAME])
# One read from EBV's shared stretch and one from each contig's own stretch, so no
# single flag removes all three; one from a kept contig, and one from each host flank
# of the masked contig.
_EBV_READS = {1: _EBV[3500:3650], 2: _EBV[500:650], 3: _EBV[7000:7150]}
_HUMAN_READS = {
    4: _CONTIGS["chr2"][1000:1150],
    5: _LEFT[200:350],
    6: _RIGHT[1000:1150],
}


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
def curator_files(tmp_path):
    """What the curator flags from: a FASTA of the two contigs, the masked one on the
    other strand, and a BED of its EBV stretch counted on that strand."""
    fasta = tmp_path / "curator.fasta"
    fasta.write_text(
        f">chrEBV\n{_CONTIGS['chrEBV']}\n>{_MASKED_NAME}\n{_revcomp(_CONTIGS[_MASKED_NAME])}\n"
    )
    bed = tmp_path / "ebv.bed"
    bed.write_text(
        f"{_MASKED_NAME}\t{_MASKED_LENGTH - _EBV_STOP}\t{_MASKED_LENGTH - _EBV_START}\tEBV\n"
    )
    return fasta, bed


@pytest.fixture
async def synced_host_actions(postgres_pool, tmp_path):
    """host-reference-add and host-reference-derive at their on-disk versions, which
    the two CLI entry points submit."""
    from qiita_control_plane.actions import load_actions, sync_actions

    for action_id, version in (("host-reference-add", "1.0.0"), ("host-reference-derive", "1.1.0")):
        dest = tmp_path / "workflows" / action_id
        dest.mkdir(parents=True)
        source = _WORKFLOWS / action_id / f"{version}.yaml"
        (dest / f"{version}.yaml").write_text(source.read_text())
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


async def _members(pool, reference_idx: int) -> dict[str, int]:
    """accession -> feature_idx of the reference's Postgres membership."""
    rows = await pool.fetch(
        "SELECT accession, feature_idx FROM qiita.reference_membership WHERE reference_idx = $1",
        reference_idx,
    )
    return {r["accession"]: r["feature_idx"] for r in rows}


def _flag_body(curator_files) -> dict:
    """The POST body `host-contig-flag add --sequence-file --mask-bed` sends."""
    from qiita_control_plane.cli._host_contig_flag import _sequences

    fasta, bed = curator_files
    args = SimpleNamespace(sequence_file=fasta, contigs=None, all_records=True, mask_bed=bed)
    sequences = _sequences(args, argparse.ArgumentParser())
    return {"sequences": sequences, "reason": "Epstein-Barr virus contamination"}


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
    curator_files,
    flight_client,
    cli_cp_client,
    human_admin_session,
    monkeypatch,
    tmp_path,
):
    from qiita_compute_orchestrator.jobs import (
        _derived_taxonomy,
        reference_derive_chunks,
        reference_mask,
    )
    from qiita_control_plane.cli._reference_derivation import do_host_reference_derive
    from qiita_control_plane.cli.reference_load import do_reference_load

    monkeypatch.setenv("PATH_DERIVED", str(tmp_path / "derived"))
    monkeypatch.setattr(
        _derived_taxonomy,
        "open_reference_taxonomy_stream",
        signed_stream_opener(data_plane, TAXONOMY_SOURCE_TABLE, "reference_taxonomy"),
    )
    chunk_stream = signed_stream_opener(data_plane, "reference_sequence_chunks", "reference_chunks")
    for job in (reference_derive_chunks, reference_mask):
        monkeypatch.setattr(job, "open_reference_chunk_stream", chunk_stream)
    token = human_admin_session["token"]
    fasta, taxonomy = source_files
    reads = _EBV_READS | _HUMAN_READS
    created: list[int] = []
    try:
        loaded = await do_reference_load(
            http=cli_cp_client,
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
        assert _host_reads(source_indexes[HOST_FILTER_INDEX_TYPE_RYPE][0], reads) == set(reads)
        chunks_before = _chunk_counts(data_plane, source)
        source_members = await _members(postgres_pool, source)

        flagged = await cli_cp_client.post(
            URL_REFERENCE_HOST_CONTIG_FLAG.format(reference_idx=source),
            json=_flag_body(curator_files),
        )
        assert flagged.status_code == 201, flagged.text

        derived = await do_host_reference_derive(
            http=cli_cp_client,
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
        # The three kept contigs and the masked copy.
        assert derived_indexes[HOST_FILTER_INDEX_TYPE_MINIMAP2][1]["num_subjects"] == 4

        # The acceptance check: EBV is no longer host; the human sequence, the masked
        # contig's flanks included, still is.
        rype = derived_indexes[HOST_FILTER_INDEX_TYPE_RYPE][0]
        assert _host_reads(rype, reads) == set(_HUMAN_READS)

        # The kept contigs as the source holds them, and a new feature for the masked
        # copy, listed under the header it was flagged by.
        members = await _members(postgres_pool, target)
        kept = {n: f for n, f in source_members.items() if n not in ("chrEBV", _MASKED_NAME)}
        assert {n: f for n, f in members.items() if n != _MASKED_NAME} == kept
        masked_feature = members[_MASKED_NAME]
        assert masked_feature not in source_members.values()
        everything = sorted(members.values())
        assert [
            f
            for (f,) in _lake(
                data_plane,
                "SELECT feature_idx FROM qiita_lake.reference_membership WHERE reference_idx = ?"
                " ORDER BY 1",
                [target],
            )
        ] == everything
        # The masked copy inherits its contig's lineage.
        assert _lake(
            data_plane,
            "SELECT feature_idx, genus, species FROM qiita_lake.reference_taxonomy"
            " WHERE reference_idx = ? ORDER BY 1",
            [target],
        ) == [(f, "Homo", "Homo sapiens") for f in everything]

        # The masked copy is the contig on its stored strand with the EBV stretch as
        # Ns: the reverse-complement BED was placed back onto the stored bytes.
        contig = _CONTIGS[_MASKED_NAME]
        expected = contig[:_EBV_START] + "N" * (_EBV_STOP - _EBV_START) + contig[_EBV_STOP:]
        assert _lake(
            data_plane,
            f"SELECT {reassemble_chunks_expr()}"
            " FROM qiita_lake.reference_sequence_chunks WHERE feature_idx = ?",
            [masked_feature],
        ) == [(expected,)]
        # Only the masked copy was registered into the chunks table: the kept contigs'
        # rows are the source's, unduplicated, and the source's own contig is untouched.
        assert _chunk_counts(data_plane, source) == chunks_before
    finally:
        # The derived reference first: a reference something was derived from is
        # refused deletion, even with force (which covers the completed tickets).
        # No orchestrator purge: the indexes are under tmp_path.
        from qiita_control_plane.main import app as cp_app

        monkeypatch.setattr(cp_app.state, "compute_backend_client", None)
        for reference_idx in reversed(created):
            resp = await cli_cp_client.delete(
                URL_REFERENCE_BY_IDX.format(reference_idx=reference_idx), params={"force": "true"}
            )
            assert resp.status_code == 200, resp.text

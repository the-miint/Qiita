"""End-to-end: derive a reference holding only some of its source's genomes.

The source is loaded the production way (`qiita reference load`'s entry point over the
ASGI control plane, a live data plane and LocalBackend) with three genomes: A and B
each carry a chromosome and an identical plasmid, which is one feature linked to both,
and C a chromosome. `qiita reference derive-genome-subset`'s entry point then derives
the reference holding A and C, and reference-genome-subset-derive fills it in.

The derived reference holds A's and C's members, the shared plasmid included, with the
source's lineage of each, in Postgres and in the lake, and no chunk of its own; the
sylph build of it stages A and C as its genomes, which leaves the plasmid's pair with B
out of its database.

The derive job reaches the data plane with the data plane's secret
(`signed_stream_opener`) rather than a ticket from the control plane.
"""

from __future__ import annotations

import random
import uuid
from pathlib import Path

import duckdb
import pytest
from qiita_common.api_paths import URL_REFERENCE_BY_IDX, URL_REFERENCE_DERIVATION
from qiita_common.models import ReferenceStatus, WorkTicketState
from qiita_common.taxonomy import TAXONOMY_SOURCE_TABLE, rank_columns_sql

from _runner_helpers import signed_stream_opener
from conftest import ducklake_connect

_WORKFLOWS = Path(__file__).resolve().parents[2] / "workflows"


def _random_dna(seed: int, length: int) -> str:
    return "".join(random.Random(seed).choices("ACGT", k=length))


_PLASMID = _random_dna(9, 3000)
_CONTIGS = {
    "chromA": _random_dna(1, 4000),
    "plasmidA": _PLASMID,
    "chromB": _random_dna(2, 4000),
    "plasmidB": _PLASMID,
    "chromC": _random_dna(3, 4000),
}
_GENOME_OF = {"chromA": "A", "plasmidA": "A", "chromB": "B", "plasmidB": "B", "chromC": "C"}
_LINEAGE = {
    "A": "d__Bacteria; p__Bacillota; c__Bacilli; o__Lactobacillales; f__; g__; s__",
    "B": "d__Bacteria; p__Bacillota; c__Bacilli; o__Bacillales; f__; g__; s__",
    "C": "d__Archaea; p__Euryarchaeota; c__; o__; f__; g__; s__",
}


@pytest.fixture
def source_files(tmp_path):
    """The source's FASTA, taxonomy and genome map, its genome ids unique to the run."""
    suffix = uuid.uuid4().hex[:8]
    genome_ids = {g: f"G{suffix}{g}" for g in "ABC"}
    fasta = tmp_path / "source.fasta"
    fasta.write_text("".join(f">{name}\n{seq}\n" for name, seq in _CONTIGS.items()))
    taxonomy = tmp_path / "taxonomy.parquet"
    genome_map = tmp_path / "genome_map.parquet"
    with duckdb.connect() as conn:
        conn.execute("CREATE TABLE t (feature_id VARCHAR, taxonomy VARCHAR)")
        conn.executemany(
            "INSERT INTO t VALUES (?, ?)", [(n, _LINEAGE[g]) for n, g in _GENOME_OF.items()]
        )
        conn.execute(f"COPY t TO '{taxonomy}' (FORMAT PARQUET)")
        conn.execute(
            "CREATE TABLE g (read_id VARCHAR, genome_source VARCHAR, genome_source_id VARCHAR)"
        )
        conn.executemany(
            "INSERT INTO g VALUES (?, 'genbank', ?)",
            [(n, genome_ids[g]) for n, g in _GENOME_OF.items()],
        )
        conn.execute(f"COPY g TO '{genome_map}' (FORMAT PARQUET)")
    return fasta, taxonomy, genome_map, genome_ids


@pytest.fixture
async def synced_actions(postgres_pool, tmp_path):
    """reference-add and reference-genome-subset-derive at their on-disk versions,
    which the two CLI entry points submit."""
    from qiita_control_plane.actions import load_actions, sync_actions

    for action_id, version in (
        ("reference-add", "1.0.0"),
        ("reference-genome-subset-derive", "1.0.0"),
    ):
        dest = tmp_path / "workflows" / action_id
        dest.mkdir(parents=True)
        (dest / f"{version}.yaml").write_text(
            (_WORKFLOWS / action_id / f"{version}.yaml").read_text()
        )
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


def _lake(data_plane, sql: str, params: list) -> list[tuple]:
    conn = ducklake_connect(data_plane["data_path"])
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


async def _members(pool, reference_idx: int) -> dict[str, int]:
    rows = await pool.fetch(
        "SELECT accession, feature_idx FROM qiita.reference_membership WHERE reference_idx = $1",
        reference_idx,
    )
    return {r["accession"]: r["feature_idx"] for r in rows}


async def test_a_genome_subset_holds_its_genomes_members_and_lineage(
    postgres_pool,
    data_plane,
    synced_actions,
    source_files,
    flight_client,
    cli_cp_client,
    human_admin_session,
    monkeypatch,
    tmp_path,
):
    from qiita_compute_orchestrator.jobs import _derived_taxonomy
    from qiita_control_plane.cli._reference_derivation import do_genome_subset_derive
    from qiita_control_plane.cli.reference_load import do_reference_load
    from qiita_control_plane.runner._reference import (
        SYLPH_GENOME_BINDING,
        _stage_sylph_build_inputs,
    )

    monkeypatch.setattr(
        _derived_taxonomy,
        "open_reference_taxonomy_stream",
        signed_stream_opener(data_plane, TAXONOMY_SOURCE_TABLE, "reference_taxonomy"),
    )
    token = human_admin_session["token"]
    fasta, taxonomy, genome_map, genome_ids = source_files
    created: list[int] = []
    try:
        loaded = await do_reference_load(
            http=cli_cp_client,
            token=token,
            flight_client=flight_client,
            fasta_path=fasta,
            taxonomy_path=taxonomy,
            genome_map_path=genome_map,
            name=f"subset-e2e-{uuid.uuid4()}",
            version="1.0",
            poll_interval_seconds=0.1,
            timeout_seconds=300,
        )
        source = loaded["reference_idx"]
        created.append(source)
        assert loaded["work_ticket"]["state"] == WorkTicketState.COMPLETED, loaded["work_ticket"]
        source_members = await _members(postgres_pool, source)
        # The two plasmids are one feature, listed under the lesser accession.
        assert set(source_members) == {"chromA", "plasmidA", "chromB", "chromC"}
        chunks_before = _lake(
            data_plane,
            "SELECT feature_idx, count(*) FROM qiita_lake.reference_sequence_chunks"
            " GROUP BY 1 ORDER BY 1",
            [],
        )

        derived = await do_genome_subset_derive(
            http=cli_cp_client,
            token=token,
            source_reference_idx=source,
            name=f"subset-e2e-{uuid.uuid4()}",
            version="ac",
            genome_source="genbank",
            genome_source_ids=[genome_ids["A"], genome_ids["C"]],
            poll_interval_seconds=0.1,
            timeout_seconds=300,
        )
        target = derived["reference_idx"]
        created.append(target)
        assert derived["work_ticket"]["state"] == WorkTicketState.COMPLETED, derived["work_ticket"]
        assert derived["action_context"] == {"source_reference_idx": source}

        reference = await postgres_pool.fetchrow(
            "SELECT status, is_host FROM qiita.reference WHERE reference_idx = $1", target
        )
        assert (reference["status"], reference["is_host"]) == (ReferenceStatus.ACTIVE, False)
        read = await cli_cp_client.get(URL_REFERENCE_DERIVATION.format(reference_idx=target))
        assert read.status_code == 200, read.text
        assert read.json()["kept_genome_count"] == 2

        # A's and C's members as the source holds them; the plasmid B shares is kept.
        members = await _members(postgres_pool, target)
        assert members == {n: source_members[n] for n in ("chromA", "plasmidA", "chromC")}
        kept = sorted(members.values())
        assert [
            f
            for (f,) in _lake(
                data_plane,
                "SELECT feature_idx FROM qiita_lake.reference_membership WHERE reference_idx = ?"
                " ORDER BY 1",
                [target],
            )
        ] == kept
        # Each kept feature's lineage is the source's.
        lineage = (
            f"SELECT feature_idx, {rank_columns_sql()}, ncbi_taxon_id"
            " FROM qiita_lake.reference_taxonomy WHERE reference_idx = ? ORDER BY 1"
        )
        source_lineage = _lake(data_plane, lineage, [source])
        assert _lake(data_plane, lineage, [target]) == [r for r in source_lineage if r[0] in kept]
        assert len(source_lineage) == len(source_members)
        # No sequence was registered: the kept features' chunks are the source's.
        assert (
            _lake(
                data_plane,
                "SELECT feature_idx, count(*) FROM qiita_lake.reference_sequence_chunks"
                " GROUP BY 1 ORDER BY 1",
                [],
            )
            == chunks_before
        )

        # A sylph build of it holds A and C, so the plasmid's pair with B is left out.
        staged = await _stage_sylph_build_inputs(postgres_pool, target, tmp_path / "sylph")
        genome_idxs = {
            r["source_id"]: r["genome_idx"]
            for r in await postgres_pool.fetch(
                "SELECT source_id, genome_idx FROM qiita.genome WHERE source_id = ANY($1)",
                list(genome_ids.values()),
            )
        }
        with duckdb.connect() as conn:
            got = conn.execute(
                f"SELECT genome_idx FROM read_parquet('{staged[SYLPH_GENOME_BINDING]}') ORDER BY 1"
            ).fetchall()
        assert [g for (g,) in got] == sorted(
            [genome_idxs[genome_ids["A"]], genome_idxs[genome_ids["C"]]]
        )
    finally:
        # The derived reference first: a reference something was derived from is
        # refused deletion, even with force. No orchestrator purge: nothing was built.
        from qiita_control_plane.main import app as cp_app

        monkeypatch.setattr(cp_app.state, "compute_backend_client", None)
        for reference_idx in reversed(created):
            resp = await cli_cp_client.delete(
                URL_REFERENCE_BY_IDX.format(reference_idx=reference_idx), params={"force": "true"}
            )
            assert resp.status_code == 200, resp.text

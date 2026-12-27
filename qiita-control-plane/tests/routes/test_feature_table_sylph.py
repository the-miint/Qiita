"""Route tests for POST /feature-table with the sylph-profile method.

A sylph run stores two values per (processed sample, reference genome), so a request
names which one; its rows are genomes, named by their exported-feature handle, with no
sequence; a genome's lineage under a named reference is its members' there. The
amplicon tests in `test_feature_table.py` cover what the method does not change (the
cohort, access, refusals before any read). The data-plane read and the handle mint are
stubbed; the members are real Postgres rows.
"""

import contextlib
import re
import uuid

import pyarrow as pa
import pytest
from qiita_common.api_paths import URL_FEATURE_TABLE
from qiita_common.feature_table_stream import FEATURE_TABLE_MEDIA_TYPE, read_feature_table
from qiita_common.models import ReferenceStatus
from qiita_common.sylph_constants import SYLPH_PROFILE_TABLE
from qiita_common.taxonomy import RANK_COLUMNS

from qiita_control_plane.repositories.processing import mint_processing
from qiita_control_plane.testing.db_seeds import (
    cleanup_reference_graph,
    seed_bare_feature,
    seed_bare_reference,
    seed_feature_genome,
    seed_genome,
    seed_reference_membership,
)

from .test_feature_table import _qb, _qm, _stub_taxonomy, _taxonomy_table

pytestmark = pytest.mark.db


async def _seed_reference(db) -> dict:
    """A reference a sylph run names, and its public handle."""
    reference_idx = await seed_bare_reference(db, label="sylph-ft")
    row = await db.fetchrow(
        "SELECT name, version FROM qiita.reference WHERE reference_idx = $1", reference_idx
    )
    return {
        "reference_idx": reference_idx,
        "handle": {"name": row["name"], "version": row["version"]},
    }


async def _mint_sylph_run(db, owner_idx, prep_sample_idxs, *, reference_idx):
    params = {
        "workflow": "sylph-profile",
        "version": "1.1.0",
        "sylph_mask_idx": 11,
        "sylph_reference_idx": reference_idx,
        "probe": str(uuid.uuid4()),
    }
    async with db.acquire() as conn:
        run = await mint_processing(conn, workflow="sylph-profile", version="1.1.0", params=params)
    await db.execute(
        "INSERT INTO qiita.exported_identifier (processing_idx, prep_sample_idx, created_by_idx)"
        " SELECT $1, unnest($2::bigint[]), $3",
        run["processing_idx"],
        sorted(prep_sample_idxs),
        owner_idx,
    )
    return run["processing_idx"]


@pytest.fixture
async def sylph_run(role_keyed_clients, pool_alignment_seed, monkeypatch):
    """A sylph run that profiled ps_a and ps_c, the data-plane read stubbed to genomes
    500 (in both) and 600 (in ps_a only), and the genome mint stubbed to a handle per
    genome."""
    seed, db = pool_alignment_seed, role_keyed_clients["pool"]
    reference = await _seed_reference(db)
    references = [reference["reference_idx"]]
    processing_idx = await _mint_sylph_run(
        db,
        seed["owner_idx"],
        [seed["ps_a"], seed["ps_c"]],
        reference_idx=reference["reference_idx"],
    )
    runs = [processing_idx]
    fetched: list[str] = []
    minted: list[dict] = []

    @contextlib.contextmanager
    def _open(*, data_plane_url, signing_key, cohort, table):
        fetched.append(table)
        rows = [(s.processing_idx, s.prep_sample_idx, 500) for s in cohort.samples]
        rows += [(r, p, 600) for r, p, _ in rows if p == seed["ps_a"]]
        n = len(rows)
        answer = pa.table(
            {
                "prep_sample_idx": pa.array([p for _, p, _ in rows], pa.int64()),
                "processing_idx": pa.array([r for r, _, _ in rows], pa.int64()),
                "genome_idx": pa.array([g for _, _, g in rows], pa.int64()),
                "sequence_abundance": pa.array([float(g) / 100 for _, _, g in rows]),
                "taxonomic_abundance": pa.array([float(g) / 10 for _, _, g in rows]),
                "adjusted_ani": pa.array([99.0] * n),
                "naive_ani": pa.array([98.0] * n),
                "eff_cov": pa.array([1.0] * n),
                "kmers_reassigned": pa.array([None] * n, pa.int64()),
            }
        )
        yield pa.RecordBatchReader.from_batches(answer.schema, answer.to_batches())

    async def _labels(pool, *, source, created_by_idx, feature_idx):
        minted.append({"key": source.axis.feature_key, "idx": sorted(feature_idx)})
        ids = sorted(feature_idx)
        return pa.table(
            {
                source.axis.feature_key: pa.array(ids, pa.int64()),
                "export_feature_id": pa.array([f"QF{g}" for g in ids], pa.string()),
            }
        )

    monkeypatch.setattr("qiita_control_plane.routes.feature_table.open_table", _open)
    monkeypatch.setattr("qiita_control_plane.routes.feature_table.mint_feature_labels", _labels)
    qb = {seed[ps]: await _qb(db, seed[ps]) for ps in ("ps_a", "ps_b", "ps_c")}
    yield {
        "processing_idx": processing_idx,
        "runs": runs,
        "fetched": fetched,
        "minted": minted,
        "qb": qb,
        "reference": reference,
        "references": references,
        **seed,
    }
    # Narrower than the entity sweep on purpose: the prep_samples are the shared seed's,
    # and only this fixture's runs, their QMs and its references are its own.
    await db.execute(
        "DELETE FROM qiita.exported_identifier WHERE processing_idx = ANY($1::bigint[])", runs
    )
    await db.execute("DELETE FROM qiita.processing WHERE processing_idx = ANY($1::bigint[])", runs)
    await db.execute(
        "DELETE FROM qiita.reference WHERE reference_idx = ANY($1::bigint[])", references
    )


def _body(run, *prep_samples, value="taxonomic_abundance", **parameters):
    body = {
        "method": "sylph-profile",
        "biosample": {"values": [run["qb"][run[p]] for p in prep_samples]},
    }
    if value is not None:
        body["value"] = value
    if parameters:
        body["parameters"] = parameters
    return body


async def _post(client, body):
    return await client.post(URL_FEATURE_TABLE, json=body)


async def test_a_sylph_table_is_genomes_by_processed_samples_with_no_sequence(
    role_keyed_clients, sylph_run
):
    run, db = sylph_run, role_keyed_clients["pool"]
    resp = await _post(role_keyed_clients["wet"], _body(run, "ps_a", "ps_c"))
    assert resp.status_code == 200, resp.text
    assert resp.headers["content-type"] == FEATURE_TABLE_MEDIA_TYPE
    samples, rows = read_feature_table(resp.content)
    assert samples.method == "sylph-profile"
    assert samples.value_kind == "taxonomic_abundance"
    # The reference is named by its public handle, never its idx.
    assert samples.model_dump(mode="json")["parameters"] == {
        "sylph_reference": run["reference"]["handle"]
    }
    assert "reference_idx" not in samples.model_dump_json()
    assert rows.column_names == ["sample", "feature", "value"]
    qm_a = await _qm(db, run["processing_idx"], run["ps_a"])
    qm_c = await _qm(db, run["processing_idx"], run["ps_c"])
    assert sorted(zip(*rows.to_pydict().values(), strict=True)) == sorted(
        [(qm_a, "QF500", 50.0), (qm_a, "QF600", 60.0), (qm_c, "QF500", 50.0)]
    )
    # Only the values are read, and the genomes are what the mint names.
    assert run["fetched"] == [SYLPH_PROFILE_TABLE]
    assert run["minted"] == [{"key": "genome_idx", "idx": [500, 600]}]


async def test_the_value_names_the_column(role_keyed_clients, sylph_run):
    resp = await _post(
        role_keyed_clients["wet"], _body(sylph_run, "ps_a", value="sequence_abundance")
    )
    assert resp.status_code == 200, resp.text
    samples, rows = read_feature_table(resp.content)
    assert samples.value_kind == "sequence_abundance"
    assert sorted(rows.column("value").to_pylist()) == [5.0, 6.0]


async def test_a_request_naming_no_value_is_refused_before_any_read(role_keyed_clients, sylph_run):
    resp = await _post(role_keyed_clients["wet"], _body(sylph_run, "ps_a", value=None))
    assert resp.status_code == 422, resp.text
    assert "name one in the request's `value` field" in resp.json()["detail"]
    assert sylph_run["fetched"] == []


async def test_a_reference_parameter_naming_no_reference_is_404(role_keyed_clients, sylph_run):
    missing = {"name": f"no-such-{uuid.uuid4().hex[:8]}", "version": "1"}
    body = _body(sylph_run, "ps_a", sylph_reference=missing)
    resp = await _post(role_keyed_clients["wet"], body)
    assert resp.status_code == 404, resp.text
    assert f"no reference named ({missing['name']!r}, '1')" in resp.json()["detail"]
    assert sylph_run["fetched"] == []


async def test_runs_against_different_references_are_refused_until_one_is_named(
    role_keyed_clients, sylph_run
):
    run, db = sylph_run, role_keyed_clients["pool"]
    second = await _seed_reference(db)
    run["references"].append(second["reference_idx"])
    other = await _mint_sylph_run(
        db, run["owner_idx"], [run["ps_a"]], reference_idx=second["reference_idx"]
    )
    run["runs"].append(other)
    resp = await _post(role_keyed_clients["wet"], _body(run, "ps_a"))
    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    # Each reference by its name and version, never by its reference_idx.
    assert "runs disagree on sylph_reference" in detail, detail
    labels = [f"{r['handle']['name']} {r['handle']['version']}" for r in (run["reference"], second)]
    without_labels = detail
    for label in labels:
        assert label in detail, detail
        # A small idx can occur inside a name or a version ("1.0").
        without_labels = without_labels.replace(label, "")
    for reference in (run["reference"], second):
        assert not re.search(rf"\b{reference['reference_idx']}\b", without_labels), detail
    assert "sylph_reference_idx" not in detail, detail
    assert run["fetched"] == []

    resp = await _post(
        role_keyed_clients["wet"], _body(run, "ps_a", sylph_reference=second["handle"])
    )
    assert resp.status_code == 200, resp.text
    samples, rows = read_feature_table(resp.content)
    assert set(rows.column("sample").to_pylist()) == {await _qm(db, other, run["ps_a"])}


@pytest.fixture
async def genome_reference(role_keyed_clients, sylph_run, monkeypatch):
    """A reference in which genome 500's stand-in has two member features and genome
    600's stand-in none, the stub read's genome_idxs rewritten to the real genomes."""
    db = role_keyed_clients["pool"]
    reference_idx = await seed_bare_reference(db, label="sylph-ft")
    named = await db.fetchrow(
        "SELECT name, version FROM qiita.reference WHERE reference_idx = $1", reference_idx
    )
    await db.execute(
        "UPDATE qiita.reference SET status = $2 WHERE reference_idx = $1",
        reference_idx,
        ReferenceStatus.ACTIVE.value,
    )
    with_members, _ = await seed_genome(db)
    without_members, _ = await seed_genome(db)
    elsewhere, _ = await seed_genome(db)
    features = [await seed_bare_feature(db) for _ in range(3)]
    for f in features[:2]:
        await seed_reference_membership(db, reference_idx=reference_idx, feature_idx=f)
        await seed_feature_genome(db, feature_idx=f, genome_idx=with_members)
    # A member of genome 500 outside the reference: not read for its lineage.
    await seed_feature_genome(db, feature_idx=features[2], genome_idx=with_members)
    import qiita_control_plane.routes.feature_table as route

    stubbed = route.open_table
    swap = {500: with_members, 600: without_members}

    @contextlib.contextmanager
    def _open(**kwargs):
        with stubbed(**kwargs) as reader:
            table = reader.read_all()
        genomes = [swap[g] for g in table.column("genome_idx").to_pylist()]
        table = table.set_column(
            table.schema.get_field_index("genome_idx"), "genome_idx", pa.array(genomes, pa.int64())
        )
        yield pa.RecordBatchReader.from_batches(table.schema, table.to_batches())

    monkeypatch.setattr(route, "open_table", _open)
    yield {
        "reference_idx": reference_idx,
        "name": named["name"],
        "version": named["version"],
        "with_members": with_members,
        "without_members": without_members,
        "features": features,
    }
    await cleanup_reference_graph(
        db,
        reference_idx=reference_idx,
        feature_idxs=features,
        genome_idxs=[with_members, without_members, elsewhere],
    )


async def test_a_genomes_lineage_is_read_for_its_members_in_the_reference(
    role_keyed_clients, sylph_run, genome_reference, monkeypatch
):
    ref = genome_reference
    first, second, _ = ref["features"]
    seen = _stub_taxonomy(
        monkeypatch,
        _taxonomy_table(
            [
                (first, "Bacteria", "Bacillota", None, None, None, None, None, None),
                (second, "Archaea", None, None, None, None, None, None, None),
            ]
        ),
    )
    body = _body(sylph_run, "ps_a")
    body["taxonomy"] = {"name": ref["name"], "version": ref["version"]}
    resp = await _post(role_keyed_clients["wet"], body)
    assert resp.status_code == 200, resp.text
    # Only the genomes' members in the named reference are read.
    assert seen == [(ref["reference_idx"], sorted([first, second]))]
    _, rows = read_feature_table(resp.content)
    by_genome = {r["feature"]: r for r in rows.to_pylist()}
    # The lowest classified member speaks for the genome.
    assert by_genome[f"QF{ref['with_members']}"]["domain"] == "d__Bacteria"
    assert by_genome[f"QF{ref['with_members']}"]["phylum"] == "p__Bacillota"
    # A genome with no member in the reference keeps its row, unclassified.
    assert all(by_genome[f"QF{ref['without_members']}"][r] is None for r in RANK_COLUMNS)


async def test_the_members_are_staged_off_the_event_loop(
    role_keyed_clients, sylph_run, genome_reference, monkeypatch
):
    """The members' conversion and staging scale with the genomes' members, so they
    run with the table's other staging, off the loop."""
    import threading

    from qiita_control_plane.stored_feature_table import StagedTable

    loop_thread, threads = threading.get_ident(), []
    stage = StagedTable.stage_members

    def _stage(self, members):
        threads.append(threading.get_ident())
        return stage(self, members)

    monkeypatch.setattr(StagedTable, "stage_members", _stage)
    _stub_taxonomy(monkeypatch, _taxonomy_table([]))
    body = _body(sylph_run, "ps_a")
    body["taxonomy"] = {
        "name": genome_reference["name"],
        "version": genome_reference["version"],
    }
    resp = await _post(role_keyed_clients["wet"], body)
    assert resp.status_code == 200, resp.text
    assert len(threads) == 1
    assert loop_thread not in threads

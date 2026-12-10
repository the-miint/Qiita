"""Route tests for POST /feature-table.

One request — a method, its parameters, and a study or a list of biosamples, each
named by any of its identifiers —
answered as one body carrying the table's columns, values and features. The fixture
runs are amplicon. A column is a processed sample (a live QM of a matching run), named
by its QM. Access is all-or-nothing over the cohort, checked before the data plane is
read. The data-plane read is stubbed; its scope is pinned by the data plane's own
tests.
"""

import contextlib
import hashlib
import json
import uuid

import pyarrow as pa
import pyarrow.flight as flight
import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.amplicon_constants import (
    AMPLICON_MEMBERSHIP_VISIBLE_TABLE,
    AMPLICON_SEQUENCE_TABLE,
)
from qiita_common.api_paths import URL_FEATURE_TABLE
from qiita_common.auth_constants import Scope
from qiita_common.feature_table_stream import FEATURE_TABLE_MEDIA_TYPE, read_feature_table
from qiita_common.flight_stream import StreamRowCountMismatch
from qiita_common.models.processing import ProcessingStatus
from qiita_common.models.reference import CLASSIFYING_REFERENCE_KINDS, ReferenceStatus
from qiita_common.taxonomy import RANK_COLUMNS

from qiita_control_plane.auth.token import mint_api_token
from qiita_control_plane.repositories import IncompleteMintError
from qiita_control_plane.repositories.processing import (
    mint_processing,
    transition_processing_status,
)
from qiita_control_plane.testing.db_seeds import (
    seed_bare_reference,
    seed_prep_sample_to_study_link,
    seed_sequenced_prep_sample,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph

from .conftest import swap_grant_for_public_default

pytestmark = pytest.mark.db

ASV = "ACGTACGT"
PARAMS = {"workflow": "amplicon", "version": "1.1.0", "trim": 150, "orient_primer": False}


async def _mint_run(db, owner_idx, prep_sample_idxs, **params):
    async with db.acquire() as conn:
        run = await mint_processing(
            conn,
            workflow="amplicon",
            version="1.1.0",
            params={**PARAMS, **params, "probe": str(uuid.uuid4())},
        )
    await db.execute(
        "INSERT INTO qiita.exported_identifier (processing_idx, prep_sample_idx, created_by_idx)"
        " SELECT $1, unnest($2::bigint[]), $3",
        run["processing_idx"],
        sorted(prep_sample_idxs),
        owner_idx,
    )
    return run["processing_idx"]


async def _deprecate(db, processing_idxs, by_idx):
    for processing_idx in processing_idxs:
        await transition_processing_status(
            db,
            processing_idx=processing_idx,
            status=ProcessingStatus.DEPRECATED,
            reason="test",
            superseded_by=None,
            principal_idx=by_idx,
        )


@pytest.fixture
async def amplicon_run(role_keyed_clients, pool_alignment_seed, monkeypatch):
    """An amplicon run that counted ps_a + ps_c (study_1) and ps_b (study_2), and
    the data-plane fetch stubbed to one ASV seen in every requested sample."""
    seed, db = pool_alignment_seed, role_keyed_clients["pool"]
    cohort = [seed["ps_a"], seed["ps_b"], seed["ps_c"]]
    processing_idx = await _mint_run(db, seed["owner_idx"], cohort)
    runs = [processing_idx]
    fetched: list[tuple[str, list[int], list[int]]] = []

    def _fetch(*, data_plane_url, signing_key, cohort, table):
        processing_idxs, prep_sample_idxs = cohort.runs, cohort.prep_sample_idxs
        fetched.append((table, list(processing_idxs), list(prep_sample_idxs)))
        if table == AMPLICON_SEQUENCE_TABLE:
            return _sequences()
        # One row per processed sample, as the lake stores them: a run's counts cover
        # only the prep_samples it processed.
        rows = [(s.processing_idx, s.prep_sample_idx) for s in cohort.samples]
        return pa.table(
            {
                "prep_sample_idx": pa.array([p for _, p in rows], pa.int64()),
                "processing_idx": pa.array([r for r, _ in rows], pa.int64()),
                "feature_idx": pa.array([77] * len(rows), pa.int64()),
                "count": pa.array(range(1, len(rows) + 1), pa.int64()),
            }
        )

    async def _labels(pool, *, source, created_by_idx, feature_idx):
        # Stand in for the exported-feature mint (tested separately): a deterministic
        # QF per feature_idx, so the route tests assert handles, not minted idxs.
        fids = sorted(feature_idx)
        return pa.table(
            {
                "feature_idx": pa.array(fids, pa.int64()),
                "export_feature_id": pa.array([f"QF{f}" for f in fids], pa.string()),
            }
        )

    monkeypatch.setattr("qiita_control_plane.routes.feature_table.open_table", _opening(_fetch))
    monkeypatch.setattr("qiita_control_plane.routes.feature_table.mint_feature_labels", _labels)
    # The public handles a caller names the cohort by: each prep_sample's biosample's QB,
    # and each study's QS.
    qb = {seed[ps]: await _qb(db, seed[ps]) for ps in ("ps_a", "ps_b", "ps_c", "ps_d", "ps_e")}
    qs = {seed[s]: await _qs(db, seed[s]) for s in ("study_1", "study_2")}
    yield {
        "processing_idx": processing_idx,
        "fetch": _fetch,
        "runs": runs,
        "fetched": fetched,
        "qb": qb,
        "qs": qs,
        **seed,
    }
    # Outside the entity sweep: a run is a fleet-wide qiita.processing identity, not part
    # of any entity's graph, so this fixture deletes the runs it minted, and their QMs
    # first, which reference them. The seed's own sweep then finds no QM left to clear.
    await db.execute(
        "DELETE FROM qiita.exported_identifier WHERE processing_idx = ANY($1::bigint[])", runs
    )
    await db.execute("DELETE FROM qiita.processing WHERE processing_idx = ANY($1::bigint[])", runs)


async def _qm(db, processing_idx, prep_sample_idx):
    return await db.fetchval(
        "SELECT export_id FROM qiita.exported_identifier"
        " WHERE processing_idx = $1 AND prep_sample_idx = $2",
        processing_idx,
        prep_sample_idx,
    )


async def _qb(db, prep_sample_idx):
    return await db.fetchval(
        "SELECT ee.export_entity_id FROM qiita.prep_sample ps"
        " JOIN qiita.exported_entity ee ON ee.biosample_idx = ps.biosample_idx"
        " WHERE ps.idx = $1",
        prep_sample_idx,
    )


async def _qs(db, study_idx):
    return await db.fetchval(
        "SELECT export_entity_id FROM qiita.exported_entity WHERE study_idx = $1", study_idx
    )


async def _set_accession(db, prep_sample_idx, accession):
    await db.execute(
        "UPDATE qiita.biosample SET ena_sample_accession = $1"
        " WHERE idx = (SELECT biosample_idx FROM qiita.prep_sample WHERE idx = $2)",
        accession,
        prep_sample_idx,
    )


def _sequences() -> pa.Table:
    return pa.table(
        {
            "feature_idx": pa.array([77], pa.int64()),
            "sequence_length_bp": pa.array([len(ASV)], pa.int64()),
            "sequence": pa.array([ASV], pa.string()),
        }
    )


def _opening(fetch):
    """A stub `open_table` over `fetch`, a stub that returns the read as a table."""

    @contextlib.contextmanager
    def _open(**kwargs):
        table = fetch(**kwargs)
        yield pa.RecordBatchReader.from_batches(table.schema, table.to_batches())

    return _open


def _answer(resp):
    """The stream's columns (as JSON), its values, and its distinct features."""
    assert resp.headers["content-type"] == FEATURE_TABLE_MEDIA_TYPE
    samples, rows = read_feature_table(resp.content)
    features = pa.Table.from_pylist(
        list(
            {
                r["feature"]: r
                for r in rows.select(["feature", "sequence", "length", "md5"]).to_pylist()
            }.values()
        )
    )
    return samples.model_dump(), rows.select(["sample", "feature", "value"]), features


def _body(*, study=None, biosamples=None, key=None, method="amplicon", **parameters):
    """A request naming the cohort by a study's QS or by biosamples' QBs, or by `key`."""
    body = {"method": method}
    if parameters:
        body["parameters"] = parameters
    if study is not None:
        body["study"] = {"value": study} if key is None else {"key": key, "value": study}
    if biosamples is not None:
        body["biosample"] = (
            {"values": biosamples} if key is None else {"key": key, "values": biosamples}
        )
    return body


def _qbs(run, *prep_sample_keys):
    return [run["qb"][run[k]] for k in prep_sample_keys]


async def _post(client, body):
    return await client.post(URL_FEATURE_TABLE, json=body)


async def test_one_answer_carries_the_columns_values_and_features(role_keyed_clients, amplicon_run):
    run, db = amplicon_run, role_keyed_clients["pool"]
    cohort = sorted([run["ps_a"], run["ps_b"], run["ps_c"]])
    resp = await _post(role_keyed_clients["wet"], _body(biosamples=[run["qb"][p] for p in cohort]))
    assert resp.status_code == 200, resp.text
    samples, values, features = _answer(resp)
    qms = [await _qm(db, run["processing_idx"], p) for p in cohort]

    assert samples["method"] == "amplicon"
    assert samples["value_kind"] == "count"
    # The settings the table's runs share, whether or not the request named them.
    assert samples["parameters"] == {
        "trim": 150,
        "orient_primer": False,
        "sortmerna_reference": None,
    }
    assert samples["samples"] == [
        {"export_id": qm, "biosample": await _qb(db, p)} for qm, p in zip(qms, cohort, strict=True)
    ]
    assert values.column_names == ["sample", "feature", "value"]
    assert sorted(zip(*values.to_pydict().values(), strict=True)) == sorted(
        (qm, "QF77", float(i + 1)) for i, qm in enumerate(qms)
    )
    assert features.to_pylist() == [
        {
            "feature": "QF77",
            "sequence": ASV,
            "length": len(ASV),
            "md5": hashlib.md5(ASV.encode()).hexdigest(),
        }
    ]
    # Each table read once, under the one scope.
    assert sorted(run["fetched"]) == sorted(
        (t, [run["processing_idx"]], cohort)
        for t in (AMPLICON_MEMBERSHIP_VISIBLE_TABLE, AMPLICON_SEQUENCE_TABLE)
    )


async def test_a_column_is_its_qm_and_the_accession_names_its_biosample(
    role_keyed_clients, amplicon_run
):
    """Every column is named by its QM, as `feature-table build` names them; a deposited
    accession is the biosample's public name, the key for joining metadata."""
    run, db = amplicon_run, role_keyed_clients["pool"]
    accession = f"SAMEA{uuid.uuid4().int % 10**9}"
    await _set_accession(db, run["ps_a"], accession)
    try:
        resp = await _post(role_keyed_clients["wet"], _body(biosamples=_qbs(run, "ps_a")))
        assert resp.status_code == 200, resp.text
        samples, values, _ = _answer(resp)
        qm = await _qm(db, run["processing_idx"], run["ps_a"])
        assert samples["samples"] == [{"export_id": qm, "biosample": accession}]
        assert set(values.column("sample").to_pylist()) == {qm}
    finally:
        await _set_accession(db, run["ps_a"], None)


@pytest.fixture
async def sortmerna_references(role_keyed_clients, pool_alignment_seed):
    """Two SortMeRNA references, each named by its public (name, version)."""
    db, seed = role_keyed_clients["pool"], pool_alignment_seed
    refs = [
        dict(
            await db.fetchrow(
                "SELECT reference_idx, name, version FROM qiita.reference WHERE reference_idx = $1",
                await seed_bare_reference(db, label="sortmerna", created_by_idx=seed["owner_idx"]),
            )
        )
        for _ in range(2)
    ]
    yield refs
    # A run's params hold no foreign key, so the references go in any order with them.
    await db.execute(
        "DELETE FROM qiita.reference WHERE reference_idx = ANY($1::bigint[])",
        [r["reference_idx"] for r in refs],
    )


def _handle(ref):
    return {"name": ref["name"], "version": ref["version"]}


async def test_one_prep_sample_in_two_runs_over_one_reference_is_two_columns(
    role_keyed_clients, amplicon_run, sortmerna_references
):
    """Two runs over one SortMeRNA reference, of two workflow versions, that both
    processed ps_a: two processed samples, so two columns, each under its own QM. Naming
    the reference leaves out the fixture's run, which records none, and the answer
    reports it by its handle."""
    run, db = amplicon_run, role_keyed_clients["pool"]
    ref = sortmerna_references[0]
    first, second = [
        await _mint_run(
            db,
            run["owner_idx"],
            [run["ps_a"]],
            version=version,
            sortmerna_reference_idx=ref["reference_idx"],
        )
        for version in ("1.0.0", "1.1.0")
    ]
    run["runs"] += [first, second]
    body = _body(biosamples=_qbs(run, "ps_a"), sortmerna_reference=_handle(ref))
    resp = await _post(role_keyed_clients["wet"], body)
    assert resp.status_code == 200, resp.text
    samples, values, _ = _answer(resp)
    assert samples["parameters"]["sortmerna_reference"] == _handle(ref)
    assert set(values.column("sample").to_pylist()) == {
        await _qm(db, first, run["ps_a"]),
        await _qm(db, second, run["ps_a"]),
    }
    assert {(t, tuple(r)) for t, r, _ in run["fetched"]} == {
        (t, (first, second)) for t in (AMPLICON_MEMBERSHIP_VISIBLE_TABLE, AMPLICON_SEQUENCE_TABLE)
    }


async def test_runs_over_different_sortmerna_references_are_refused_by_name(
    role_keyed_clients, amplicon_run, sortmerna_references
):
    """A SortMeRNA reference filters for one target gene, so runs over two may hold two
    genes: the refusal names each reference by its name and version, never its idx."""
    run, db = amplicon_run, role_keyed_clients["pool"]
    for ref in sortmerna_references:
        run["runs"].append(
            await _mint_run(
                db, run["owner_idx"], [run["ps_a"]], sortmerna_reference_idx=ref["reference_idx"]
            )
        )
    resp = await _post(role_keyed_clients["wet"], _body(biosamples=_qbs(run, "ps_a")))
    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    for ref in sortmerna_references:
        assert f"{ref['name']} {ref['version']}" in detail, detail
    assert "none recorded" in detail and "sortmerna_reference_idx" not in detail, detail
    assert run["fetched"] == []


async def test_a_reference_since_deleted_is_refused_as_one(
    role_keyed_clients, amplicon_run, sortmerna_references
):
    """A run's params keep a deleted reference's idx, which names nothing to cite: alone
    it is refused, and among other references it is named as deleted. The delete gate
    refuses a reference a run names, so this state exists only where the reference was
    deleted before that gate was added; the raw DELETE stands in for that delete."""
    run, db = amplicon_run, role_keyed_clients["pool"]
    gone, kept = sortmerna_references
    for ref in (gone, kept):
        run["runs"].append(
            await _mint_run(
                db, run["owner_idx"], [run["ps_a"]], sortmerna_reference_idx=ref["reference_idx"]
            )
        )
    await db.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", gone["reference_idx"])
    resp = await _post(role_keyed_clients["wet"], _body(biosamples=_qbs(run, "ps_a")))
    assert resp.status_code == 409, resp.text
    assert "a reference since deleted" in resp.json()["detail"], resp.text

    await _deprecate(db, [run["processing_idx"], run["runs"][-1]], run["owner_idx"])
    resp = await _post(role_keyed_clients["wet"], _body(biosamples=_qbs(run, "ps_a")))
    assert resp.status_code == 409, resp.text
    assert "since deleted, so the table cannot name it" in resp.json()["detail"], resp.text
    assert run["fetched"] == []


async def test_a_reference_no_reference_carries_404s(role_keyed_clients, amplicon_run):
    run = amplicon_run
    body = _body(
        biosamples=_qbs(run, "ps_a"),
        sortmerna_reference={"name": f"sortmerna-{uuid.uuid4().hex[:8]}", "version": "1.0"},
    )
    resp = await _post(role_keyed_clients["wet"], body)
    assert resp.status_code == 404, resp.text
    assert "no reference named" in resp.json()["detail"], resp.text
    assert run["fetched"] == []


async def test_values_outside_the_cohorts_run_and_prep_sample_pairs_are_dropped(
    role_keyed_clients, amplicon_run, monkeypatch
):
    """The data plane filters runs and prep_samples as two independent lists, so it also
    returns a pair the cohort does not hold: here the second run's rows for ps_c, which
    landed without a QM. Those rows are dropped before the relabel, not refused."""
    run, db = amplicon_run, role_keyed_clients["pool"]
    second = await _mint_run(db, run["owner_idx"], [run["ps_a"]])
    run["runs"].append(second)

    def _cross_product(*, data_plane_url, signing_key, cohort, table):
        if table == AMPLICON_SEQUENCE_TABLE:
            return _sequences()
        pairs = [(r, p) for r in cohort.runs for p in cohort.prep_sample_idxs]
        return pa.table(
            {
                "prep_sample_idx": pa.array([p for _, p in pairs], pa.int64()),
                "processing_idx": pa.array([r for r, _ in pairs], pa.int64()),
                "feature_idx": pa.array([77] * len(pairs), pa.int64()),
                "count": pa.array([1] * len(pairs), pa.int64()),
            }
        )

    monkeypatch.setattr(
        "qiita_control_plane.routes.feature_table.open_table", _opening(_cross_product)
    )
    resp = await _post(role_keyed_clients["wet"], _body(biosamples=_qbs(run, "ps_a", "ps_c")))
    assert resp.status_code == 200, resp.text
    assert sorted(_answer(resp)[1].column("sample").to_pylist()) == sorted(
        [
            await _qm(db, run["processing_idx"], run["ps_a"]),
            await _qm(db, run["processing_idx"], run["ps_c"]),
            await _qm(db, second, run["ps_a"]),
        ]
    )


async def test_runs_that_disagree_are_refused_naming_what_to_choose(
    role_keyed_clients, amplicon_run
):
    """The cohort's runs differ in trim, so their features do not compare: the refusal
    lists each setting found, and naming one in `parameters` selects its runs."""
    run, db = amplicon_run, role_keyed_clients["pool"]
    other = await _mint_run(db, run["owner_idx"], [run["ps_a"]], trim=100)
    run["runs"].append(other)

    resp = await _post(role_keyed_clients["wet"], _body(biosamples=_qbs(run, "ps_a")))
    assert resp.status_code == 409, resp.text
    detail = resp.json()["detail"]
    assert "trim=100" in detail and "trim=150" in detail, detail
    assert run["fetched"] == []

    resp = await _post(role_keyed_clients["wet"], _body(biosamples=_qbs(run, "ps_a"), trim=100))
    assert resp.status_code == 200, resp.text
    samples, values, _ = _answer(resp)
    assert samples["parameters"]["trim"] == 100
    assert set(values.column("sample").to_pylist()) == {await _qm(db, other, run["ps_a"])}


async def test_a_parameter_matches_as_json_compares_it(role_keyed_clients, amplicon_run):
    """A parameter matches a run's stored setting as JSON compares them: 150 matches the
    stored 150, and "150" does not."""
    run = amplicon_run
    body = _body(biosamples=_qbs(run, "ps_a"), trim=150)
    assert (await _post(role_keyed_clients["wet"], body)).status_code == 200
    resp = await _post(role_keyed_clients["wet"], _body(biosamples=_qbs(run, "ps_a"), trim="150"))
    assert resp.status_code == 404, resp.text


async def test_a_deprecated_run_is_not_selected(role_keyed_clients, amplicon_run):
    run, db = amplicon_run, role_keyed_clients["pool"]
    other = await _mint_run(db, run["owner_idx"], [run["ps_a"]], trim=100)
    run["runs"].append(other)
    await _deprecate(db, [other], run["owner_idx"])
    resp = await _post(role_keyed_clients["wet"], _body(biosamples=_qbs(run, "ps_a")))
    assert resp.status_code == 200, resp.text
    assert set(_answer(resp)[1].column("sample").to_pylist()) == {
        await _qm(db, run["processing_idx"], run["ps_a"])
    }


@pytest.mark.parametrize(
    ("body", "fragment"),
    [
        ({"method": "long-read-assembly"}, "serves amplicon"),
        ({"reference": "gg2"}, "takes the parameters"),
        ({"sortmerna_reference": 7}, "take a reference's name and version"),
        ({"trim": {"name": "a", "version": "1"}}, "take a reference's name and version"),
    ],
    ids=["unserved method", "unknown parameter", "reference by idx", "reference for a value"],
)
async def test_refuses_what_the_method_does_not_take(
    role_keyed_clients, amplicon_run, body, fragment
):
    """Refused before any lookup: the study is one no value names, which would be a 404
    if it were looked up first."""
    run = amplicon_run
    request = _body(study="QS999999999999")
    if "method" in body:
        request["method"] = body["method"]
    else:
        request["parameters"] = body
    resp = await _post(role_keyed_clients["wet"], request)
    assert resp.status_code == 422, resp.text
    assert fragment in resp.json()["detail"], resp.text
    assert run["fetched"] == []


async def test_a_named_biosample_no_matching_run_processed_404s(role_keyed_clients, amplicon_run):
    run = amplicon_run
    resp = await _post(role_keyed_clients["wet"], _body(biosamples=_qbs(run, "ps_a", "ps_e")))
    assert resp.status_code == 404, resp.text
    assert run["fetched"] == []


async def test_a_named_biosample_withdrawn_at_ena_404s_saying_so(role_keyed_clients, amplicon_run):
    """ps_c was processed, but ENA no longer makes its sequencing data available: the
    refusal names it as that, apart from a biosample that no run processed (ps_e)."""
    run, db = amplicon_run, role_keyed_clients["pool"]
    await db.execute(
        "UPDATE qiita.sequenced_sample SET ena_status = 'suppressed' WHERE prep_sample_idx = $1",
        run["ps_c"],
    )
    resp = await _post(
        role_keyed_clients["wet"], _body(biosamples=_qbs(run, "ps_a", "ps_c", "ps_e"))
    )
    assert resp.status_code == 404, resp.text
    detail = resp.json()["detail"]
    assert f"ENA no longer makes available: ['{run['qb'][run['ps_c']]}']" in detail
    assert f"processed: ['{run['qb'][run['ps_e']]}']" in detail
    assert run["fetched"] == []


async def test_refuses_a_partially_readable_cohort_whole(role_keyed_clients, amplicon_run):
    """The reader sees study_1 only; ps_b is study_2's. Nothing is fetched."""
    run = amplicon_run
    resp = await _post(role_keyed_clients["user"], _body(biosamples=_qbs(run, "ps_a", "ps_b")))
    assert resp.status_code == 403, resp.text
    assert run["fetched"] == []


async def test_a_study_names_its_processed_samples(role_keyed_clients, amplicon_run):
    run, db = amplicon_run, role_keyed_clients["pool"]
    resp = await _post(role_keyed_clients["user"], _body(study=run["qs"][run["study_1"]]))
    assert resp.status_code == 200, resp.text
    assert [c["export_id"] for c in _answer(resp)[0]["samples"]] == [
        await _qm(db, run["processing_idx"], p) for p in sorted([run["ps_a"], run["ps_c"]])
    ]


async def test_a_public_default_study_names_its_processed_samples_without_a_grant(
    role_keyed_clients, amplicon_run
):
    """With the reader's grant on study_1 swapped for its public default, the read rule
    admits them through that default (docs/architecture/data-model.md, "Who reads a
    study's data"): the study's table is the one a grantee gets."""
    run, db = amplicon_run, role_keyed_clients["pool"]
    await swap_grant_for_public_default(
        db, study_idx=run["study_1"], principal_idx=run["reader_idx"]
    )
    resp = await _post(role_keyed_clients["user"], _body(study=run["qs"][run["study_1"]]))
    assert resp.status_code == 200, resp.text
    assert [c["export_id"] for c in _answer(resp)[0]["samples"]] == [
        await _qm(db, run["processing_idx"], p) for p in sorted([run["ps_a"], run["ps_c"]])
    ]


@pytest.mark.parametrize("table", ["prep_sample", "biosample"])
async def test_a_study_cohort_leaves_out_a_retired_prep_sample_or_biosample(
    role_keyed_clients, amplicon_run, table
):
    """A study cohort reads the rows a roster read includes, as a biosample cohort does:
    retiring ps_c, or its biosample, drops its QM from study_1's table."""
    run, db = amplicon_run, role_keyed_clients["pool"]
    where = (
        "idx = $2"
        if table == "prep_sample"
        else "idx = (SELECT biosample_idx FROM qiita.prep_sample WHERE idx = $2)"
    )
    await db.execute(
        f"UPDATE qiita.{table} SET retired = true, retired_at = now(), retired_by_idx = $1"
        f" WHERE {where}",
        run["owner_idx"],
        run["ps_c"],
    )
    resp = await _post(role_keyed_clients["user"], _body(study=run["qs"][run["study_1"]]))
    assert resp.status_code == 200, resp.text
    assert [c["export_id"] for c in _answer(resp)[0]["samples"]] == [
        await _qm(db, run["processing_idx"], run["ps_a"])
    ]


@pytest.mark.parametrize(
    ("cohort", "scope"),
    [("study", Scope.STUDY_READ), ("biosample", Scope.BIOSAMPLE_READ)],
)
async def test_a_token_without_the_lookup_scope_is_refused_before_names_resolve(
    role_keyed_clients, amplicon_run, cohort, scope
):
    """A token may carry a subset of its role's scopes. One holding prep_sample:read but
    not the lookup's scope is refused 403 naming that scope, so it never learns which
    values exist: the value here names nothing, which would otherwise be a 404."""
    from qiita_control_plane.main import app

    plaintext, _ = await mint_api_token(
        role_keyed_clients["pool"],
        principal_idx=role_keyed_clients["wet_session"]["principal_idx"],
        label="prep-sample-read-only",
        scopes=[Scope.PREP_SAMPLE_READ],
    )
    body = (
        _body(study="QS999999999999") if cohort == "study" else _body(biosamples=["QB999999999999"])
    )
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {plaintext}"},
    ) as narrow:
        resp = await _post(narrow, body)
    assert resp.status_code == 403, resp.text
    assert str(scope) in resp.json()["detail"]
    assert amplicon_run["fetched"] == []


async def test_a_value_that_names_no_study_404s(role_keyed_clients, amplicon_run):
    resp = await _post(role_keyed_clients["wet"], _body(study="QS999999999999"))
    assert resp.status_code == 404, resp.text


async def test_an_unreadable_named_biosample_403s_before_the_unprocessed_404(
    role_keyed_clients, amplicon_run
):
    """The named biosamples' prep_samples are authorized before the cohort is resolved,
    so a caller who may not read one is refused 403, never handed the 404 that lists
    which named biosamples no run processed. ps_b is study_2's (unreadable to user);
    ps_e's biosample is unprocessed."""
    run = amplicon_run
    resp = await _post(role_keyed_clients["user"], _body(biosamples=_qbs(run, "ps_b", "ps_e")))
    assert resp.status_code == 403, resp.text
    assert run["fetched"] == []


async def test_a_study_cohort_over_the_cap_413s(role_keyed_clients, amplicon_run, monkeypatch):
    """A study cohort has no request-model bound, so it is capped at resolve: wider than
    MAX_COHORT_PREP_SAMPLE_IDX is refused (413) rather than buffered into one response."""
    monkeypatch.setattr("qiita_control_plane.stored_feature_table.MAX_COHORT_PREP_SAMPLE_IDX", 1)
    run = amplicon_run
    resp = await _post(role_keyed_clients["user"], _body(study=run["qs"][run["study_1"]]))
    assert resp.status_code == 413, resp.text
    assert run["fetched"] == []


async def test_biosamples_spanning_more_prep_samples_than_the_cap_413(
    role_keyed_clients, amplicon_run, monkeypatch
):
    """A biosample cohort is bounded by its values, not its prep_samples, so it is capped
    at resolve too."""
    monkeypatch.setattr("qiita_control_plane.stored_feature_table.MAX_COHORT_PREP_SAMPLE_IDX", 1)
    run = amplicon_run
    resp = await _post(role_keyed_clients["wet"], _body(biosamples=_qbs(run, "ps_a", "ps_c")))
    assert resp.status_code == 413, resp.text
    assert run["fetched"] == []


async def test_an_unreadable_study_403s_before_it_is_resolved(
    role_keyed_clients, amplicon_run, monkeypatch
):
    """A study cohort is authorized before it is resolved, so a caller who may not
    read the study learns nothing of its cohort — not its size (the 413) and not
    whether any run processed it (the 404)."""
    monkeypatch.setattr("qiita_control_plane.stored_feature_table.MAX_COHORT_PREP_SAMPLE_IDX", 0)
    run = amplicon_run
    resp = await _post(role_keyed_clients["user"], _body(study=run["qs"][run["study_2"]]))
    assert resp.status_code == 403, resp.text
    assert run["fetched"] == []


async def test_a_readable_study_with_a_prep_sample_linked_elsewhere_403s(
    role_keyed_clients, amplicon_run
):
    """Passing the study's own gate is not enough: ps_e is linked to study_1 (readable)
    and study_2 (not), so the resolved cohort is refused whole, before any read."""
    run, db = amplicon_run, role_keyed_clients["pool"]
    run["runs"].append(await _mint_run(db, run["owner_idx"], [run["ps_e"]]))
    resp = await _post(role_keyed_clients["user"], _body(study=run["qs"][run["study_1"]]))
    assert resp.status_code == 403, resp.text
    assert run["fetched"] == []


async def test_biosamples_name_their_processed_samples_by_any_identifier(
    role_keyed_clients, amplicon_run
):
    """A biosample is named by any identifier kind the biosample lookup takes: here by
    its idx rather than its QB. The columns are the same."""
    run, db = amplicon_run, role_keyed_clients["pool"]
    biosample_idx = await db.fetchval(
        "SELECT biosample_idx FROM qiita.prep_sample WHERE idx = $1", run["ps_a"]
    )
    resp = await _post(role_keyed_clients["wet"], _body(biosamples=[str(biosample_idx)], key="idx"))
    assert resp.status_code == 200, resp.text
    assert [c["export_id"] for c in _answer(resp)[0]["samples"]] == [
        await _qm(db, run["processing_idx"], run["ps_a"])
    ]


async def test_each_processed_prep_sample_of_a_biosample_is_a_column(
    role_keyed_clients, amplicon_run
):
    """A biosample with two prep_samples a matching run processed (two library
    preps) is two columns, each under its own QM."""
    run, db = amplicon_run, role_keyed_clients["pool"]
    biosample_idx = await db.fetchval(
        "SELECT biosample_idx FROM qiita.prep_sample WHERE idx = $1", run["ps_a"]
    )
    second = await seed_sequenced_prep_sample(
        db, biosample_idx=biosample_idx, owner_idx=run["owner_idx"]
    )
    await seed_prep_sample_to_study_link(
        db, prep_sample_idx=second, study_idx=run["study_1"], created_by_idx=run["owner_idx"]
    )
    rerun = await _mint_run(db, run["owner_idx"], [second])
    run["runs"].append(rerun)
    try:
        resp = await _post(role_keyed_clients["wet"], _body(biosamples=_qbs(run, "ps_a")))
        assert resp.status_code == 200, resp.text
        assert {c["export_id"] for c in _answer(resp)[0]["samples"]} == {
            await _qm(db, run["processing_idx"], run["ps_a"]),
            await _qm(db, rerun, second),
        }
    finally:
        # The rerun's QM for the seed's ps_a is outside `second`'s sweep, and it must go
        # before the fixture deletes the rerun (`runs`), which it references.
        await db.execute("DELETE FROM qiita.exported_identifier WHERE processing_idx = $1", rerun)
        await teardown_entity_graph(db, study_idxs=[], biosample_idxs=[], prep_sample_idxs=[second])


async def test_a_value_that_names_no_biosample_is_refused_with_every_such_value(
    role_keyed_clients, amplicon_run
):
    """As the bulk biosample link refuses: a 422 naming every value that resolves to no
    live biosample, before anything is read."""
    run = amplicon_run
    resp = await _post(
        role_keyed_clients["wet"],
        _body(biosamples=[*_qbs(run, "ps_a"), "QB999999999998", "QB999999999999"]),
    )
    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert "QB999999999998" in detail and "QB999999999999" in detail, detail
    assert run["fetched"] == []


async def test_a_study_named_by_an_accession(role_keyed_clients, amplicon_run):
    run, db = amplicon_run, role_keyed_clients["pool"]
    accession = f"PRJEB{uuid.uuid4().int % 10**6}"
    await db.execute(
        "UPDATE qiita.study SET bioproject_accession = $1 WHERE idx = $2",
        accession,
        run["study_1"],
    )
    try:
        resp = await _post(
            role_keyed_clients["user"], _body(study=accession, key="bioproject_accession")
        )
        assert resp.status_code == 200, resp.text
        assert len(_answer(resp)[0]["samples"]) == 2
    finally:
        await db.execute(
            "UPDATE qiita.study SET bioproject_accession = NULL WHERE idx = $1", run["study_1"]
        )


@pytest.mark.parametrize(
    "body",
    [
        {"method": "amplicon"},
        {"method": "amplicon", "study": {"value": "QS1"}, "biosample": {"values": ["QB1"]}},
        {"study": {"value": "QS1"}},
        {"method": "amplicon", "study": {"value": "QS1"}, "parameters": {"trim": [150]}},
        {"method": "amplicon", "study": {"value": "QS1"}, "parameters": {"trim": float("nan")}},
        {"method": "amplicon", "study": {"value": "QS1"}, "parameters": {"trim": float("inf")}},
        {"method": "amplicon", "study": {"value": "QS1"}, "processing_idx": [1]},
        {"method": "amplicon", "study_idx": 1},
        {"method": "amplicon", "study": {"key": "idx", "value": "1"}},
        {"method": "amplicon", "biosample": {"values": ["QB1", "QB1"]}},
        {"method": "amplicon", "biosample": {"key": "idx", "values": ["one"]}},
        {"method": "amplicon", "biosample": {"values": []}},
    ],
    ids=[
        "no samples",
        "both cohorts",
        "no method",
        "non-scalar parameter",
        "NaN parameter",
        "infinite parameter",
        "runs named",
        "study by internal idx",
        "study key not a study identifier",
        "repeated biosample",
        "malformed biosample idx",
        "no biosamples",
    ],
)
async def test_rejects_a_malformed_request(role_keyed_clients, amplicon_run, body):
    # Encoded here rather than by httpx, which refuses NaN; a client that sends it is
    # what the non-finite cases test.
    resp = await role_keyed_clients["wet"].post(
        URL_FEATURE_TABLE,
        content=json.dumps(body),
        headers={"content-type": "application/json"},
    )
    assert resp.status_code == 422, resp.text


@pytest.mark.parametrize(
    "failure",
    [
        flight.FlightUnavailableError("data plane down"),
        StreamRowCountMismatch("the stream ended early"),
    ],
    ids=["unavailable", "short stream"],
)
async def test_a_data_plane_failure_is_a_502(
    role_keyed_clients, amplicon_run, monkeypatch, failure
):
    def _fail(**_):
        raise failure

    monkeypatch.setattr("qiita_control_plane.routes.feature_table.open_table", _opening(_fail))
    resp = await _post(role_keyed_clients["wet"], _body(biosamples=_qbs(amplicon_run, "ps_a")))
    assert resp.status_code == 502, resp.text


async def test_values_and_sequences_read_at_different_times_502_to_retry(
    role_keyed_clients, amplicon_run, monkeypatch
):
    """The values and their sequences are two reads; a value whose feature the sequences
    read did not return means the lake changed between them, so the caller retries."""
    fetch = amplicon_run["fetch"]

    def _skewed(**kwargs):
        table = fetch(**kwargs)
        return table.slice(0, 0) if kwargs["table"] == AMPLICON_SEQUENCE_TABLE else table

    monkeypatch.setattr("qiita_control_plane.routes.feature_table.open_table", _opening(_skewed))
    run = amplicon_run
    resp = await _post(role_keyed_clients["user"], _body(study=run["qs"][run["study_1"]]))
    assert resp.status_code == 502, resp.text
    assert "retry" in resp.json()["detail"]


def _repeated(sequences: pa.Table) -> pa.Table:
    return pa.concat_tables([sequences, sequences])


def _no_sequence(value):
    def _strip(sequences: pa.Table) -> pa.Table:
        return sequences.set_column(
            2, "sequence", pa.array([value] * sequences.num_rows, pa.string())
        )

    return _strip


@pytest.mark.parametrize(
    ("fault", "detail"),
    [
        (_repeated, "more than one sequence row"),
        (_no_sequence(None), "with no sequence"),
        (_no_sequence(""), "with no sequence"),
    ],
    ids=["repeated row", "NULL sequence", "empty sequence"],
)
async def test_a_refused_table_mints_nothing(
    role_keyed_clients, amplicon_run, monkeypatch, fault, detail
):
    """A stored-data fault is refused before the mint, so no permanent handle is left for
    a table that was never published: a 500 saying which fault."""
    fetch, minted = amplicon_run["fetch"], []

    def _faulty(**kwargs):
        table = fetch(**kwargs)
        return fault(table) if kwargs["table"] == AMPLICON_SEQUENCE_TABLE else table

    async def _mint(*_, **kwargs):
        minted.append(kwargs["feature_idx"])

    monkeypatch.setattr("qiita_control_plane.routes.feature_table.open_table", _opening(_faulty))
    monkeypatch.setattr("qiita_control_plane.routes.feature_table.mint_feature_labels", _mint)
    run = amplicon_run
    resp = await _post(role_keyed_clients["user"], _body(study=run["qs"][run["study_1"]]))
    assert resp.status_code == 500, resp.text
    assert detail in resp.json()["detail"]
    assert minted == []


async def test_the_table_is_staged_and_relabeled_off_the_event_loop(
    role_keyed_clients, amplicon_run, monkeypatch
):
    import threading

    from qiita_control_plane.stored_feature_table import StagedTable

    loop_thread, threads = threading.get_ident(), []
    read, relabel = StagedTable.read, StagedTable.relabel

    def _read(self, *args):
        threads.append(threading.get_ident())
        return read(self, *args)

    def _relabel(self, *args):
        threads.append(threading.get_ident())
        return relabel(self, *args)

    monkeypatch.setattr(StagedTable, "read", _read)
    monkeypatch.setattr(StagedTable, "relabel", _relabel)
    run = amplicon_run
    resp = await _post(role_keyed_clients["user"], _body(study=run["qs"][run["study_1"]]))
    assert resp.status_code == 200, resp.text
    assert len(threads) == 2
    assert loop_thread not in threads


async def test_a_value_whose_feature_cannot_be_named_is_a_500_without_its_idx(
    role_keyed_clients, amplicon_run, monkeypatch
):
    """A stored value naming a feature with no feature row is a server fault: a 500 that
    says so, without the internal feature_idx, which the caller never sent."""

    async def _incomplete(*_, **__):
        raise IncompleteMintError({"genome_idx": [], "feature_idx": [77]})

    monkeypatch.setattr("qiita_control_plane.routes.feature_table.mint_feature_labels", _incomplete)
    run = amplicon_run
    resp = await _post(role_keyed_clients["user"], _body(study=run["qs"][run["study_1"]]))
    assert resp.status_code == 500, resp.text
    assert "no feature record" in resp.json()["detail"]
    assert "77" not in resp.text


async def test_requires_auth(role_keyed_clients, amplicon_run):
    from httpx import ASGITransport, AsyncClient

    from qiita_control_plane.main import app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await _post(anon, _body(study="QS1"))
    assert resp.status_code == 401, resp.text


# --- taxonomy -------------------------------------------------------------------------


@pytest.fixture
async def taxonomy_reference(role_keyed_clients, pool_alignment_seed):
    """A reference the request names by its public (name, version) handle; the route
    resolves it to the internal reference_idx, which stays server-side. A taxonomy
    authority, one of the two kinds that classify."""
    db, seed = role_keyed_clients["pool"], pool_alignment_seed
    name, version = f"reference-{uuid.uuid4().hex[:8]}", "1.0"
    reference_idx = await db.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, $2, $3, $4, $5) RETURNING reference_idx",
        name,
        version,
        "taxonomy_authority",
        ReferenceStatus.ACTIVE,
        seed["owner_idx"],
    )
    yield {"name": name, "version": version, "reference_idx": reference_idx}
    await db.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", reference_idx)


def _taxonomy_table(rows):
    """A reference_taxonomy_visible answer: (feature_idx, <unprefixed ranks>)."""
    cols = {"feature_idx": pa.array([r[0] for r in rows], pa.int64())}
    for i, rank in enumerate(RANK_COLUMNS, start=1):
        cols[rank] = pa.array([r[i] for r in rows], pa.string())
    return pa.table(cols)


def _classified(run, name, version):
    body = _body(biosamples=_qbs(run, "ps_a"))
    body["taxonomy"] = {"name": name, "version": version}
    return body


def _stub_taxonomy(monkeypatch, answer):
    seen = []

    @contextlib.contextmanager
    def _open(*, data_plane_url, signing_key, reference_idx, feature_idxs):
        seen.append((reference_idx, sorted(feature_idxs)))
        yield pa.RecordBatchReader.from_batches(answer.schema, answer.to_batches())

    monkeypatch.setattr("qiita_control_plane.routes.feature_table.open_taxonomy", _open)
    return seen


async def test_the_table_carries_no_taxonomy_unless_asked(
    role_keyed_clients, amplicon_run, monkeypatch
):
    seen = _stub_taxonomy(monkeypatch, _taxonomy_table([]))
    resp = await _post(role_keyed_clients["wet"], _body(biosamples=_qbs(amplicon_run, "ps_a")))
    assert resp.status_code == 200, resp.text
    samples, rows = read_feature_table(resp.content)
    assert samples.taxonomy is None
    assert not set(RANK_COLUMNS) & set(rows.column_names)
    assert seen == []


async def test_a_named_reference_classifies_each_feature(
    role_keyed_clients, amplicon_run, taxonomy_reference, monkeypatch
):
    ref = taxonomy_reference
    seen = _stub_taxonomy(
        monkeypatch,
        _taxonomy_table([(77, "Bacteria", "Bacillota", None, None, None, None, None, None)]),
    )
    resp = await _post(
        role_keyed_clients["wet"], _classified(amplicon_run, ref["name"], ref["version"])
    )
    assert resp.status_code == 200, resp.text
    # The public (name, version) resolved to the internal idx, which scopes the ticket
    # alongside the table's own features.
    assert seen == [(ref["reference_idx"], [77])]
    samples, rows = read_feature_table(resp.content)
    assert samples.taxonomy.model_dump() == {"name": ref["name"], "version": ref["version"]}
    table = rows.to_pydict()
    assert table["feature"] == ["QF77"]
    # Ranks come back with their source prefixes restored; an unresolved rank is NULL.
    assert table["domain"] == ["d__Bacteria"]
    assert table["phylum"] == ["p__Bacillota"]
    assert table["class"] == [None]


async def test_a_feature_the_reference_does_not_classify_keeps_null_ranks(
    role_keyed_clients, amplicon_run, taxonomy_reference, monkeypatch
):
    ref = taxonomy_reference
    _stub_taxonomy(monkeypatch, _taxonomy_table([]))
    resp = await _post(
        role_keyed_clients["wet"], _classified(amplicon_run, ref["name"], ref["version"])
    )
    assert resp.status_code == 200, resp.text
    table = read_feature_table(resp.content)[1].to_pydict()
    assert table["feature"] == ["QF77"]
    assert table["domain"] == [None]


async def test_a_reference_with_two_rows_for_a_feature_mints_nothing(
    role_keyed_clients, amplicon_run, taxonomy_reference, monkeypatch
):
    """A malformed reference is refused before the mint, naming the reference."""
    ref, minted = taxonomy_reference, []
    row = (77, "Bacteria", None, None, None, None, None, None, None)
    _stub_taxonomy(monkeypatch, _taxonomy_table([row, row]))

    async def _mint(*_, **kwargs):
        minted.append(kwargs["feature_idx"])

    monkeypatch.setattr("qiita_control_plane.routes.feature_table.mint_feature_labels", _mint)
    resp = await _post(
        role_keyed_clients["wet"], _classified(amplicon_run, ref["name"], ref["version"])
    )
    assert resp.status_code == 500, resp.text
    detail = resp.json()["detail"]
    assert ref["name"] in detail and "more than one row" in detail
    assert minted == []


@pytest.mark.parametrize(
    ("version", "status"),
    [("9999.9", None), (None, ReferenceStatus.LOADING)],
    ids=["unknown version", "not servable"],
)
async def test_a_reference_that_cannot_classify_is_refused_before_any_read(
    role_keyed_clients, amplicon_run, taxonomy_reference, monkeypatch, version, status
):
    """A (name, version) that no reference carries is a 404, matched on both halves; a
    reference that exists but is not active or indexing is a 409. Either is refused
    before the data plane is read."""
    ref, db = taxonomy_reference, role_keyed_clients["pool"]
    seen = _stub_taxonomy(monkeypatch, _taxonomy_table([]))
    if status is not None:
        await db.execute(
            "UPDATE qiita.reference SET status = $1 WHERE reference_idx = $2",
            status,
            ref["reference_idx"],
        )
    resp = await _post(
        role_keyed_clients["wet"],
        _classified(amplicon_run, ref["name"], version or ref["version"]),
    )
    assert resp.status_code == (404 if status is None else 409), resp.text
    assert amplicon_run["fetched"] == [] and seen == []


async def test_a_table_with_no_features_keeps_its_rank_columns_without_a_read(
    role_keyed_clients, amplicon_run, taxonomy_reference, monkeypatch
):
    """The data plane refuses a ticket with an empty feature list, so an empty table is
    answered with its rank columns and no taxonomy read."""
    ref, fetch = taxonomy_reference, amplicon_run["fetch"]
    seen = _stub_taxonomy(monkeypatch, _taxonomy_table([]))
    monkeypatch.setattr(
        "qiita_control_plane.routes.feature_table.open_table",
        _opening(lambda **kwargs: fetch(**kwargs).slice(0, 0)),
    )
    resp = await _post(
        role_keyed_clients["wet"], _classified(amplicon_run, ref["name"], ref["version"])
    )
    assert resp.status_code == 200, resp.text
    _, rows = read_feature_table(resp.content)
    assert rows.num_rows == 0
    assert set(RANK_COLUMNS) <= set(rows.column_names)
    assert seen == []


@pytest.mark.parametrize(
    "taxonomy",
    [{"name": "a-reference"}, {"name": "", "version": "1.0"}, {"reference_idx": 1}],
    ids=["no version", "blank name", "internal idx"],
)
async def test_a_malformed_reference_is_422(role_keyed_clients, amplicon_run, taxonomy):
    body = _body(biosamples=_qbs(amplicon_run, "ps_a"))
    body["taxonomy"] = taxonomy
    resp = await _post(role_keyed_clients["wet"], body)
    assert resp.status_code == 422, resp.text


@pytest.mark.parametrize(
    ("kind", "is_host"),
    [("artifact_sequence_set", False), ("sequence_reference", True)],
    ids=["artifact set", "host reference"],
)
async def test_a_reference_that_classifies_nothing_is_refused_before_any_read(
    role_keyed_clients, amplicon_run, taxonomy_reference, monkeypatch, kind, is_host
):
    """A reference that carries no taxonomy would answer every rank NULL, which reads as
    a table of unclassified features; it is refused (409) instead."""
    ref, db = taxonomy_reference, role_keyed_clients["pool"]
    seen = _stub_taxonomy(monkeypatch, _taxonomy_table([]))
    await db.execute(
        "UPDATE qiita.reference SET kind = $1, is_host = $2 WHERE reference_idx = $3",
        kind,
        is_host,
        ref["reference_idx"],
    )
    resp = await _post(
        role_keyed_clients["wet"], _classified(amplicon_run, ref["name"], ref["version"])
    )
    assert resp.status_code == 409, resp.text
    assert "classifies nothing" in resp.json()["detail"]
    assert amplicon_run["fetched"] == [] and seen == []


@pytest.mark.parametrize("kind", sorted(CLASSIFYING_REFERENCE_KINDS))
async def test_each_classifying_kind_is_read(
    role_keyed_clients, amplicon_run, taxonomy_reference, monkeypatch, kind
):
    ref, db = taxonomy_reference, role_keyed_clients["pool"]
    seen = _stub_taxonomy(monkeypatch, _taxonomy_table([]))
    await db.execute(
        "UPDATE qiita.reference SET kind = $1 WHERE reference_idx = $2", kind, ref["reference_idx"]
    )
    resp = await _post(
        role_keyed_clients["wet"], _classified(amplicon_run, ref["name"], ref["version"])
    )
    assert resp.status_code == 200, resp.text
    assert seen == [(ref["reference_idx"], [77])]


async def test_the_lineage_is_read_in_chunks_within_the_feature_cap(
    role_keyed_clients, amplicon_run, taxonomy_reference, monkeypatch
):
    """Each taxonomy ticket names at most the cap every feature-scoped ticket takes, so a
    cohort with more features is read in several."""
    ref, fetch = taxonomy_reference, amplicon_run["fetch"]
    monkeypatch.setattr("qiita_control_plane.routes.feature_table.MAX_DOGET_FEATURE_IDX", 1)

    def _two_features(**kwargs):
        table = fetch(**kwargs)
        if kwargs["table"] == AMPLICON_SEQUENCE_TABLE:
            return pa.concat_tables(
                [table, table.set_column(0, "feature_idx", pa.array([78], pa.int64()))]
            )
        return pa.concat_tables(
            [table, table.set_column(2, "feature_idx", pa.array([78] * table.num_rows))]
        )

    monkeypatch.setattr(
        "qiita_control_plane.routes.feature_table.open_table", _opening(_two_features)
    )
    seen = _stub_taxonomy(monkeypatch, _taxonomy_table([]))
    resp = await _post(
        role_keyed_clients["wet"], _classified(amplicon_run, ref["name"], ref["version"])
    )
    assert resp.status_code == 200, resp.text
    assert sorted(f for _, f in seen) == [[77], [78]]

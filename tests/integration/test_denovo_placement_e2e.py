"""`POST /assembly/{processing_idx}/placement/doget` and its ticket against the
live data plane: the route's signed ticket, the data plane's filter and its
`placement_genome_candidate_current` macro, and the Arrow names and types on the wire,
which the client checks against `PLACEMENT_CANDIDATE_SCHEMA` before staging.

The route runs in-process (`ASGITransport`), so two lookups that need a krepp index
are replaced: the reference's active krepp build and the linked krepp version. Both
only feed the params hash of the placement the route asks for; the placement
processing here is minted from the same values.

Three prep_samples of one assembly processing: one whose run of the placement is
current (a MAG of two contigs with two candidate edges, and an LCG with one), one whose
run was placed over another membership (stale), and one with no run of it (unplaced).
"""

import base64
import uuid

import pyarrow.flight as flight
import pytest
from httpx import ASGITransport, AsyncClient
from qiita_common.analytic import placement_candidate_arrow_schema
from qiita_common.api_paths import LOOPBACK_HOST, URL_ASSEMBLY_PLACEMENT_DOGET
from qiita_common.krepp import KREPP_LIBRARY
from qiita_common.placement_constants import (
    MEMBERSHIP_FINGERPRINT_SQL,
    PLACEMENT_PROCESSING_VERSION,
    PLACEMENT_PROCESSING_WORKFLOW,
)
from qiita_common.testing.library_version import library_version_stub
from qiita_control_plane.config import Settings as CPSettings
from qiita_control_plane.main import app as cp_app
from qiita_control_plane.repositories.processing import mint_processing
from qiita_control_plane.runner import placement_processing_params
from qiita_control_plane.testing.db_seeds import (
    seed_bare_reference,
    seed_biosample_with_sequenced_prep_sample,
)
from qiita_control_plane.testing.db_teardown import teardown_entity_graph

from conftest import ducklake_connect

_BUILD = 4_101
_KREPP = "e2e-krepp"
_CAP = 0.33
# (feature_idx, kind, bin_id, genome_idx) of the current run's subjects.
_CURRENT_SUBJECTS = [
    (930_001, "MAG", "bin.1", 9_301),
    (930_002, "MAG", "bin.1", 9_301),
    (930_003, "LCG", "u1ctg", 9_302),
]
# (genome_idx, edge_num, like_weight_ratio, distal_length, pendant_length)
_CANDIDATES = [
    (9_301, 11, 0.75, 0.1, 0.2),
    (9_301, 12, 0.25, 0.3, 0.4),
    (9_302, 13, 1.0, 0.5, 0.6),
]
_STALE_SUBJECT = (930_004, "LCG", "u2ctg", 9_303)


@pytest.fixture
async def seeded(postgres_pool, human_admin_session, data_plane, signing_key, monkeypatch):
    from qiita_control_plane import denovo_placement

    db = postgres_pool
    owner = human_admin_session["principal_idx"]
    samples = []
    for _ in range(3):
        samples.append(await seed_biosample_with_sequenced_prep_sample(db, owner_idx=owner))
    current, stale, unplaced = (ps for _, ps in samples)
    reference_idx = await seed_bare_reference(db, label="placement-e2e", created_by_idx=owner)
    async with db.acquire() as conn:
        version = f"v-{uuid.uuid4()}"
        assembly = (
            await mint_processing(
                conn,
                workflow="long-read-assembly",
                version=version,
                params={"workflow": "long-read-assembly", "version": version},
            )
        )["processing_idx"]
        placement = (
            await mint_processing(
                conn,
                workflow=PLACEMENT_PROCESSING_WORKFLOW,
                version=PLACEMENT_PROCESSING_VERSION,
                params=placement_processing_params(
                    assembly_processing_idx=assembly,
                    reference_index_idx=_BUILD,
                    placer_version=_KREPP,
                    cap_fraction=_CAP,
                ),
            )
        )["processing_idx"]
    await db.executemany(
        "INSERT INTO qiita.assembly_sample (processing_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, 'completed')",
        [(assembly, ps) for ps in (current, stale, unplaced)],
    )
    params_hash = bytes(
        await db.fetchval(
            "SELECT params_hash FROM qiita.processing WHERE processing_idx = $1", placement
        )
    ).hex()

    memberships = [(current, *s) for s in _CURRENT_SUBJECTS] + [(stale, *_STALE_SUBJECT)]
    lake = ducklake_connect(data_plane["data_path"])
    try:
        lake.execute(
            "INSERT INTO qiita_lake.assembly_membership"
            " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx) VALUES "
            + ", ".join(
                f"({ps}, {assembly}, '{k}', '{b}', {f}, {g})" for ps, f, k, b, g in memberships
            )
        )
        (fingerprint,) = lake.execute(
            f"SELECT {MEMBERSHIP_FINGERPRINT_SQL} FROM qiita_lake.assembly_membership"
            f" WHERE prep_sample_idx = {current} AND processing_idx = {assembly}"
        ).fetchone()
        lake.execute(
            "INSERT INTO qiita_lake.placement_run VALUES"
            f" ({current}, {placement}, {assembly}, {reference_idx}, MAP {{'batch_bases': '1'}},"
            f"  '{fingerprint}', 1, now()),"
            f" ({stale}, {placement}, {assembly}, {reference_idx}, MAP {{'batch_bases': '1'}},"
            "  'an earlier membership', 1, now())"
        )
        lake.execute(
            "INSERT INTO qiita_lake.placement_contig_status VALUES "
            + ", ".join(
                f"({ps}, {placement}, {f}, {g}, '{k}', true, 1)" for ps, f, k, _, g in memberships
            )
        )
        lake.execute(
            "INSERT INTO qiita_lake.placement_genome VALUES "
            + ", ".join(
                f"({current}, {placement}, {g}, {e}, -1.0, {lwr}, {d}, {p}, 0.0)"
                for g, e, lwr, d, p in _CANDIDATES
            )
            + f", ({stale}, {placement}, {_STALE_SUBJECT[3]}, 14, -1.0, 1.0, 0.1, 0.1, 0.0)"
        )
    finally:
        lake.close()

    async def _build(pool, idx):
        return {"reference_index_idx": _BUILD, "reference_idx": idx}

    monkeypatch.setattr(denovo_placement, "active_krepp_build", _build)
    monkeypatch.setattr(
        denovo_placement, "staged_library_version", library_version_stub(KREPP_LIBRARY, _KREPP)
    )
    cp_app.state.pool = db
    cp_app.state.settings = CPSettings(
        database_url="unused-in-test",
        flight_signing_key=signing_key,
        data_plane_url=f"grpc://{LOOPBACK_HOST}:{data_plane['port']}",
    )

    yield {
        "assembly": assembly,
        "placement": placement,
        "data_plane_url": f"grpc://{LOOPBACK_HOST}:{data_plane['port']}",
        "reference_idx": reference_idx,
        "params_hash": params_hash,
        "current": current,
        "stale": stale,
        "unplaced": unplaced,
        "token": human_admin_session["token"],
    }

    await teardown_entity_graph(
        db,
        study_idxs=[],
        biosample_idxs=[b for b, _ in samples],
        prep_sample_idxs=[ps for _, ps in samples],
    )
    await db.execute(
        "DELETE FROM qiita.processing WHERE processing_idx = ANY($1::bigint[])",
        [placement, assembly],
    )
    await db.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", reference_idx)


async def test_the_ticket_streams_the_current_runs_candidates_and_names_the_gaps(seeded):
    """The ticket streams the current run's three candidates, and one row each for the
    stale run and the prep_sample with no run, in the names and types the client
    checks; the stale run's candidate is not streamed. The answer names the placement
    by its params hash."""
    async with AsyncClient(
        transport=ASGITransport(app=cp_app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {seeded['token']}"},
    ) as client:
        resp = await client.post(
            URL_ASSEMBLY_PLACEMENT_DOGET.format(processing_idx=seeded["assembly"]),
            json={
                "reference_idx": seeded["reference_idx"],
                "prep_sample_idx": [seeded["current"], seeded["stale"], seeded["unplaced"]],
                "cap_fraction": _CAP,
            },
        )
    assert resp.status_code == 201, resp.text
    answer = resp.json()
    assert answer["placement_params_hash"] == seeded["params_hash"]
    assert answer["placements_under_other_settings"] == 0
    with flight.FlightClient(seeded["data_plane_url"]) as dp:
        table = dp.do_get(flight.Ticket(base64.b64decode(answer["ticket"]))).read_all()

    assert table.schema.remove_metadata().equals(placement_candidate_arrow_schema())
    current = [r for r in table.to_pylist() if r["run_status"] == "current"]
    assert sorted(current, key=lambda r: r["edge_num"]) == [
        {
            "prep_sample_idx": seeded["current"],
            "processing_idx": seeded["placement"],
            "genome_idx": g,
            "edge_num": e,
            "like_weight_ratio": lwr,
            "distal_length": d,
            "pendant_length": p,
            "run_status": "current",
        }
        for g, e, lwr, d, p in _CANDIDATES
    ]
    others = sorted(
        (r["prep_sample_idx"], r["processing_idx"], r["genome_idx"], r["run_status"])
        for r in table.to_pylist()
        if r["run_status"] != "current"
    )
    assert others == sorted(
        [
            (seeded["stale"], seeded["placement"], None, "stale"),
            (seeded["unplaced"], None, None, "unplaced"),
        ]
    )

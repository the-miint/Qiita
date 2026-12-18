"""Route tests for the reads `qiita assembly export` composes, as a VIEWER:

* ``GET /assembly/{prep_sample_idx}/{processing_idx}/membership`` — one run's
  membership rows, every kind, with the assembler's per-contig report, capped;
* ``GET /assembly/{processing_idx}/prep-sample`` — the samples under a run the
  caller may read;
* ``POST /assembly/{prep_sample_idx}/{processing_idx}/ticket/doget`` for
  ``bin_quality`` and ``assembly_membership``.

The caller is a plain user holding `Tier.VIEWER` on one study, which is the tier the
export is for and the one the /processing roster does not serve.
"""

import base64
import json
import secrets
import struct
import uuid

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_ASSEMBLY_GENOME_MAP,
    URL_ASSEMBLY_GENOME_MAP_DOGET,
    URL_ASSEMBLY_MEMBERSHIP,
    URL_ASSEMBLY_PREP_SAMPLE,
    URL_ASSEMBLY_RUN_DOGET,
    URL_PROCESSING_PREP_SAMPLE,
)
from qiita_common.assembly_constants import (
    ASSEMBLY_MEMBERSHIP_TABLE,
    BIN_QUALITY_TABLE,
    KIND_LCG,
    KIND_MAG,
    KIND_UNBINNED,
)
from qiita_common.models import Tier

from qiita_control_plane.repositories.processing import mint_processing
from qiita_control_plane.testing.db_seeds import (
    seed_bare_feature,
    seed_biosample_to_study_link,
    seed_biosample_with_sequenced_prep_sample,
    seed_prep_sample_to_study_link,
    seed_sequenced_sample_subtype,
    seed_study_access,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import delete_principal, teardown_entity_graph

from .conftest import swap_grant_for_public_default

pytestmark = pytest.mark.db

_TEST_SEED = b"\x00" * 32


@pytest_asyncio.fixture
async def ctx(postgres_pool, regular_user_session, human_admin_session):
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    app.state.settings = Settings(
        database_url="unused", flight_signing_key=_TEST_SEED, data_plane_url="unused"
    )
    transport = ASGITransport(app=app)
    async with (
        AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"Authorization": f"Bearer {regular_user_session['token']}"},
        ) as viewer,
        AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"Authorization": f"Bearer {human_admin_session['token']}"},
        ) as admin,
    ):
        yield {"viewer": viewer, "admin": admin}


@pytest_asyncio.fixture
async def export(postgres_pool, regular_user_session):
    """Two studies owned by someone else. The viewer holds `Tier.VIEWER` on the first
    only.

    * ``a`` — in the viewed study, with an accession and a sequenced_pool, completed
      under run ``p`` and under a second run ``q``.
    * ``b`` — in the viewed study, pending under ``p``.
    * ``c`` — in the other study, completed under ``p``.

    ``shared`` is one contig in both of ``a``'s runs: a MAG member under ``p`` and an
    UNBINNED contig under ``q``, which is the shape the export must not double. No row
    carries a ``genome_idx``, so every read here would 422 on the genome map.
    """
    db = postgres_pool
    viewer_idx = regular_user_session["principal_idx"]
    suffix = secrets.token_hex(4)
    owner = await seed_user_principal(db, prefix="assembly-export", suffix=suffix)

    async def _study(title: str) -> int:
        return await db.fetchval(
            "INSERT INTO qiita.study (owner_idx, title, created_by_idx)"
            " VALUES ($1, $2, $1) RETURNING idx",
            owner,
            f"{title}-{suffix}",
        )

    viewed, other = await _study("viewed"), await _study("other")
    await seed_study_access(
        db,
        study_idx=viewed,
        principal_idx=viewer_idx,
        access_tier=Tier.VIEWER,
        granted_by_idx=owner,
    )

    samples, biosamples = {}, {}
    for name, study in (("a", viewed), ("b", viewed), ("c", other)):
        biosamples[name], samples[name] = await seed_biosample_with_sequenced_prep_sample(
            db, owner_idx=owner
        )
        await seed_biosample_to_study_link(
            db, biosample_idx=biosamples[name], study_idx=study, created_by_idx=owner
        )
        await seed_prep_sample_to_study_link(
            db, prep_sample_idx=samples[name], study_idx=study, created_by_idx=owner
        )
    accession = f"SAMEA{suffix}"
    await db.execute(
        "UPDATE qiita.biosample SET biosample_accession = $1 WHERE idx = $2",
        accession,
        biosamples["a"],
    )
    run_idx, pool_idx, _ = await seed_sequenced_sample_subtype(
        db, prep_sample_idx=samples["a"], owner_idx=owner, sequenced_pool_item_id="a"
    )

    async def _processing(tag: str) -> int:
        version = f"v-{uuid.uuid4()}"
        async with db.acquire() as conn:
            row = await mint_processing(
                conn,
                workflow="long-read-assembly",
                version=version,
                params={"workflow": "long-read-assembly", "version": version, "tag": tag},
            )
        return row["processing_idx"]

    p, q = await _processing(f"{suffix}-p"), await _processing(f"{suffix}-q")
    await db.executemany(
        "INSERT INTO qiita.assembly_sample (processing_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, $3)",
        [
            (p, samples["a"], "completed"),
            (p, samples["b"], "pending"),
            (p, samples["c"], "completed"),
            (q, samples["a"], "completed"),
        ],
    )
    features = {n: await seed_bare_feature(db) for n in ("lcg", "mag", "shared", "unb", "c")}
    rows = [
        (samples["a"], p, KIND_LCG, "u7ctg", features["lcg"], "u7ctg_circular-yes", "yes", 30.5),
        (samples["a"], p, KIND_MAG, "bin.1", features["mag"], "u1ctg", "no", 12.0),
        (samples["a"], p, KIND_MAG, "bin.1", features["shared"], "u2ctg", "no", 11.0),
        (samples["a"], p, KIND_UNBINNED, "u9ctg", features["unb"], None, None, None),
        (samples["a"], q, KIND_UNBINNED, "u3ctg", features["shared"], "u3ctg", "no", 4.0),
        (samples["c"], p, KIND_MAG, "bin.1", features["c"], None, None, None),
    ]
    await db.executemany(
        "INSERT INTO qiita.assembly_membership"
        " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx,"
        "  raw_name, circularity, depth)"
        " VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        rows,
    )

    yield {
        "samples": samples,
        "accession": accession,
        "p": p,
        "q": q,
        "features": features,
        "viewed": viewed,
        "other": other,
        "pool_idx": pool_idx,
    }

    await teardown_entity_graph(
        db,
        study_idxs=[viewed, other],
        biosample_idxs=list(biosamples.values()),
        prep_sample_idxs=list(samples.values()),
    )
    await db.execute(
        "DELETE FROM qiita.processing WHERE processing_idx = ANY($1::bigint[])", [p, q]
    )
    await db.execute("DELETE FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
    await db.execute("DELETE FROM qiita.sequencing_run WHERE idx = $1", run_idx)
    await db.execute(
        "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])", list(features.values())
    )
    await delete_principal(db, owner)


def _membership_url(prep_sample_idx: int, processing_idx: int) -> str:
    return URL_ASSEMBLY_MEMBERSHIP.format(
        prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )


def _roster_url(processing_idx: int) -> str:
    return URL_ASSEMBLY_PREP_SAMPLE.format(processing_idx=processing_idx)


def _rows(entries) -> list[tuple]:
    return [(e["feature_idx"], e["kind"], e["bin_id"]) for e in entries]


# ---------------------------------------------------------------------------
# Membership
# ---------------------------------------------------------------------------


async def test_membership_serves_every_kind_of_one_run_to_a_viewer(ctx, export):
    """Every kind, UNBINNED included, with the attributes, in (kind, bin_id,
    feature_idx) order — and only run ``p``'s rows: the shared contig is a MAG member
    here and nothing else, though run ``q`` holds it as UNBINNED. None of the rows is
    genome-minted, which the genome map would refuse and this read does not look at."""
    f, a = export["features"], export["samples"]["a"]
    resp = await ctx["viewer"].get(_membership_url(a, export["p"]))
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert _rows(body["entries"]) == [
        (f["lcg"], KIND_LCG, "u7ctg"),
        *sorted([(f["mag"], KIND_MAG, "bin.1"), (f["shared"], KIND_MAG, "bin.1")]),
        (f["unb"], KIND_UNBINNED, "u9ctg"),
    ]
    assert body["count"] == 4
    lcg = body["entries"][0]
    assert (lcg["raw_name"], lcg["circularity"], lcg["depth"], lcg["mult"]) == (
        "u7ctg_circular-yes",
        "yes",
        30.5,
        None,
    )
    assert "genome_idx" not in lcg


async def test_membership_over_its_cap_names_the_doget_surface(ctx, export, monkeypatch):
    """Over its cap the JSON read refuses and names the uncapped form, the run mint's
    `assembly_membership` DoGet, which the same viewer can mint."""
    monkeypatch.setattr("qiita_control_plane.routes.assembly.ASSEMBLY_MEMBERSHIP_HARD_CAP", 1)
    a, p = export["samples"]["a"], export["p"]
    refused = await ctx["viewer"].get(_membership_url(a, p))
    assert refused.status_code == 413, refused.text
    assert "4 rows" in refused.json()["detail"]
    assert repr(ASSEMBLY_MEMBERSHIP_TABLE) in refused.json()["detail"]

    minted = await ctx["viewer"].post(
        URL_ASSEMBLY_RUN_DOGET.format(prep_sample_idx=a, processing_idx=p),
        json={"table": ASSEMBLY_MEMBERSHIP_TABLE},
    )
    assert minted.status_code == 201, minted.text


async def test_membership_refuses_a_sample_the_caller_cannot_read_before_existence(ctx, export):
    """403 for a sample in a study the caller holds nothing on, including for a run
    that does not exist — a 404 there would answer whether that sample assembled."""
    c = export["samples"]["c"]
    for processing_idx in (export["p"], 10**9):
        resp = await ctx["viewer"].get(_membership_url(c, processing_idx))
        assert resp.status_code == 403, resp.text


async def test_membership_404s_a_run_that_never_assembled(ctx, export):
    resp = await ctx["viewer"].get(_membership_url(export["samples"]["a"], 10**9))
    assert resp.status_code == 404, resp.text


async def test_membership_refuses_a_run_that_is_not_completed(ctx, export):
    resp = await ctx["viewer"].get(_membership_url(export["samples"]["b"], export["p"]))
    assert resp.status_code == 409, resp.text
    assert "pending" in resp.json()["detail"]


# ---------------------------------------------------------------------------
# bin_quality on the human run mint
# ---------------------------------------------------------------------------


def _ticket_payload(ticket_b64: str) -> dict:
    raw = base64.b64decode(ticket_b64)
    (length,) = struct.unpack(">I", raw[1:5])
    return json.loads(raw[5 : 5 + length])


async def test_run_mint_signs_bin_quality_for_one_run_to_a_viewer(ctx, export):
    """The filter is the run and nothing else — the shape `build_bin_quality_query`
    accepts with a one-sample cohort."""
    a, p = export["samples"]["a"], export["p"]
    resp = await ctx["viewer"].post(
        URL_ASSEMBLY_RUN_DOGET.format(prep_sample_idx=a, processing_idx=p),
        json={"table": BIN_QUALITY_TABLE},
    )
    assert resp.status_code == 201, resp.text
    payload = _ticket_payload(resp.json()["ticket"])
    assert payload["table"] == BIN_QUALITY_TABLE
    assert payload["filter"] == {"prep_sample_idx": [a], "processing_idx": [p]}


async def test_run_mint_refuses_bin_quality_for_a_sample_the_caller_cannot_read(ctx, export):
    resp = await ctx["viewer"].post(
        URL_ASSEMBLY_RUN_DOGET.format(
            prep_sample_idx=export["samples"]["c"], processing_idx=export["p"]
        ),
        json={"table": BIN_QUALITY_TABLE},
    )
    assert resp.status_code == 403, resp.text


# ---------------------------------------------------------------------------
# The export roster
# ---------------------------------------------------------------------------


async def test_roster_lists_the_samples_a_viewer_may_read(ctx, export):
    """``a`` and ``b`` with their states and accessions, not ``c``. The /processing
    roster, which narrows at the submit tier, gives this viewer none of them — the
    difference this route exists for."""
    s = export["samples"]
    resp = await ctx["viewer"].get(_roster_url(export["p"]))
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["samples"] == [
        {
            "prep_sample_idx": s["a"],
            "biosample_accession": export["accession"],
            "gate_state": "completed",
            "assembly_state": "completed",
        },
        {
            "prep_sample_idx": s["b"],
            "biosample_accession": None,
            "gate_state": "pending",
            "assembly_state": "pending",
        },
    ]
    assert body["count"] == 2

    submit_tier = await ctx["viewer"].get(
        URL_PROCESSING_PREP_SAMPLE.format(processing_idx=export["p"])
    )
    assert submit_tier.status_code == 200, submit_tier.text
    assert not {x["prep_sample_idx"] for x in submit_tier.json()["samples"]} & set(s.values())


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        pytest.param(lambda e: {"study_idx": e["viewed"]}, ["a", "b"], id="viewed-study"),
        pytest.param(lambda e: {"study_idx": e["other"]}, [], id="unreadable-study"),
        pytest.param(lambda e: {"sequenced_pool_idx": e["pool_idx"]}, ["a"], id="pool"),
        pytest.param(lambda e: {"prep_sample_idx": e["samples"]["b"]}, ["b"], id="one-sample"),
    ],
)
async def test_roster_filters(ctx, export, params, expected):
    resp = await ctx["viewer"].get(_roster_url(export["p"]), params=params(export))
    assert resp.status_code == 200, resp.text
    assert [x["prep_sample_idx"] for x in resp.json()["samples"]] == [
        export["samples"][n] for n in expected
    ]


async def test_roster_filters_by_study_for_an_admin(ctx, export):
    """The bypass role reads ``c`` too; the study filter is what narrows it."""
    resp = await ctx["admin"].get(_roster_url(export["p"]), params={"study_idx": export["other"]})
    assert [x["prep_sample_idx"] for x in resp.json()["samples"]] == [export["samples"]["c"]]


async def test_roster_refuses_a_named_sample_the_caller_cannot_read(ctx, export):
    """403 rather than an empty list, and before the run's existence is looked at."""
    for processing_idx in (export["p"], 10**9):
        resp = await ctx["viewer"].get(
            _roster_url(processing_idx), params={"prep_sample_idx": export["samples"]["c"]}
        )
        assert resp.status_code == 403, resp.text


async def test_roster_404s_an_unknown_run(ctx, export):
    resp = await ctx["viewer"].get(_roster_url(10**9))
    assert resp.status_code == 404, resp.text


async def test_roster_refuses_over_its_cap_rather_than_truncating(ctx, export, monkeypatch):
    monkeypatch.setattr("qiita_control_plane.routes.assembly.GATE_ROSTER_HARD_CAP", 1)
    resp = await ctx["admin"].get(_roster_url(export["p"]))
    assert resp.status_code == 413, resp.text


# ---------------------------------------------------------------------------
# A public default (the read rule)
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def public_export(postgres_pool, regular_user_session, export):
    """`export` with the viewer's grant on the viewed study swapped for that
    study's public default, so the viewer reads `a` and `b` through the default
    alone. The other study keeps the member default: `c` stays unreadable."""
    await swap_grant_for_public_default(
        postgres_pool,
        study_idx=export["viewed"],
        principal_idx=regular_user_session["principal_idx"],
    )
    return export


def _run_read(route: str, prep_sample_idx: int, processing_idx: int):
    """(method, url, body) for one of the reads over a single assembly run."""
    pair = {"prep_sample_idx": prep_sample_idx, "processing_idx": processing_idx}
    if route.startswith("doget-"):
        return (
            "POST",
            URL_ASSEMBLY_RUN_DOGET.format(**pair),
            {"table": route.removeprefix("doget-")},
        )
    if route == "genome-map-doget":
        return "POST", URL_ASSEMBLY_GENOME_MAP_DOGET.format(**pair), None
    url = {
        "membership": URL_ASSEMBLY_MEMBERSHIP,
        "genome-map": URL_ASSEMBLY_GENOME_MAP,
    }[route]
    return "GET", url.format(**pair), None


# The genome map answers 422 here, past the access gate: no membership row in
# `export` carries a genome_idx.
@pytest.mark.parametrize(
    ("route", "expected_status"),
    [
        ("doget-assembled_sequence", 201),
        ("doget-bin_quality", 201),
        ("membership", 200),
        ("doget-assembly_membership", 201),
        ("genome-map", 422),
        ("genome-map-doget", 422),
    ],
)
async def test_a_public_default_admits_every_run_read(ctx, public_export, route, expected_status):
    """The viewer holds no grant on the viewed study, whose default tier is
    public. The default admits a read, so every read over `a`'s run gets past
    the access gate, and `c`, in the member-default study, is still refused."""
    p = public_export["p"]
    for sample, status in (("a", expected_status), ("c", 403)):
        method, url, body = _run_read(route, public_export["samples"][sample], p)
        resp = await ctx["viewer"].request(method, url, json=body)
        assert resp.status_code == status, (sample, resp.text)


async def test_roster_narrows_through_a_public_default(ctx, public_export):
    """The roster lists `a` and `b`, read through the viewed study's public
    default, and leaves out `c`."""
    s = public_export["samples"]
    resp = await ctx["viewer"].get(_roster_url(public_export["p"]))
    assert resp.status_code == 200, resp.text
    assert sorted(x["prep_sample_idx"] for x in resp.json()["samples"]) == sorted([s["a"], s["b"]])

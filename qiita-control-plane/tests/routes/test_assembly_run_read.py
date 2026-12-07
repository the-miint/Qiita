"""Route tests for the HUMAN-facing assembly reads over one run:

* ``POST /assembly/{prep_sample_idx}/{processing_idx}/ticket/doget`` — the
  scientist-facing DoGet mint, the counterpart of the service-account one pinned in
  `test_assembly_doget.py`. Same signed filter, same surfaces; what differs is who
  may ask and how the run is authorized.
* ``GET /assembly/{prep_sample_idx}/{processing_idx}/genome-map`` — that run's
  contig -> genome lookup, the de novo arm's twin of the reference genome map.
* ``GET /assembly/{prep_sample_idx}/{processing_idx}/genome-quality/parquet`` — that
  run's genomes with their CheckM scores, behind the genome map's gates.
* ``POST /assembly/{processing_idx}/placement/parquet`` — where a cohort's genomes of
  one assembly processing sit on a reference's tree.

They are together because they share an authorization ladder that runs in the
opposite order to the alignment routes' — access first, existence second — and that
ordering is a disclosure decision worth pinning in one place.
"""

import base64
import json
import secrets
import struct
import threading
import uuid

import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.parquet as pq
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.analytic import (
    DENOVO_PLACEMENT_COLUMNS,
    PLACEMENT_METADATA_OTHER_SETTINGS,
    PLACEMENT_METADATA_PARAMS_HASH,
    PLACEMENT_METADATA_STALE_PREP_SAMPLES,
    PLACEMENT_METADATA_UNPLACED_PREP_SAMPLES,
)
from qiita_common.api_paths import (
    URL_ASSEMBLY_GENOME_MAP,
    URL_ASSEMBLY_GENOME_MAP_PARQUET,
    URL_ASSEMBLY_GENOME_QUALITY_PARQUET,
    URL_ASSEMBLY_PLACEMENT_PARQUET,
    URL_ASSEMBLY_RUN_DOGET,
)
from qiita_common.assembly_constants import (
    ASSEMBLED_SEQUENCE_CHUNKS_TABLE,
    ASSEMBLED_SEQUENCE_TABLE,
    BIN_QUALITY_TABLE,
    KIND_LCG,
    KIND_MAG,
)
from qiita_common.auth_constants import Scope
from qiita_common.models import ProcessingStatus
from qiita_common.placement_constants import PLACEMENT_GENOME_CANDIDATE_TABLE

from qiita_control_plane.denovo_genome_quality import genome_quality_parquet
from qiita_control_plane.repositories.processing import (
    mint_processing,
    transition_processing_status,
)
from qiita_control_plane.routes._helpers import REFERENCE_NOT_FOUND_DETAIL
from qiita_control_plane.testing.db_seeds import (
    seed_bare_feature,
    seed_bare_reference,
    seed_biosample_with_sequenced_prep_sample,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import delete_principal, teardown_entity_graph
from qiita_control_plane.testing.flight import fake_bin_quality, fake_placement

pytestmark = pytest.mark.db

_TEST_SEED = b"\x00" * 32


def _decode_ticket_payload(ticket_b64: str) -> dict:
    """Parse the JSON payload out of a base64 signed Flight ticket.

    Wire format: <1B version><4B payload_len><payload><64B Ed25519 signature><8B expiry>.
    """
    raw = base64.b64decode(ticket_b64)
    payload_len = struct.unpack(">I", raw[1:5])[0]
    return json.loads(raw[5 : 5 + payload_len])


@pytest_asyncio.fixture
async def ctx(postgres_pool, regular_user_session, human_admin_session):
    """Anonymous, plain-user and admin clients.

    The admin is the one that gets past `authorize_prep_sample_cohort` here: the
    seeded samples carry no study link the plain user could hold a tier on, so that
    user is this module's 403 case rather than a second happy path.
    """
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=_TEST_SEED,
        data_plane_url="unused",
    )
    transport = ASGITransport(app=app)

    async with (
        AsyncClient(transport=transport, base_url="http://test") as anon,
        AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"Authorization": f"Bearer {regular_user_session['token']}"},
        ) as user,
        AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"Authorization": f"Bearer {human_admin_session['token']}"},
        ) as admin,
    ):
        yield {"anon": anon, "user": user, "admin": admin}


@pytest_asyncio.fixture
async def run(postgres_pool):
    """One assembly run of two contigs in two bins, both genome-minted, plus a
    second run of the same sample that is deliberately left UNMINTED.

    The second run is what discriminates the map's completeness refusal: it is a
    real run with real contigs whose `genome_idx` is NULL, which is exactly the
    pre-backfill state the 422 exists for — and it is a different run of the same
    sample, so a check that keyed on the sample alone would refuse both.
    """
    suffix = secrets.token_hex(4)
    principal_idx = await seed_user_principal(
        postgres_pool, prefix="assembly-run-read", suffix=suffix
    )
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        postgres_pool, owner_idx=principal_idx
    )

    async def _processing(tag: str) -> int:
        version = f"v-{uuid.uuid4()}"
        async with postgres_pool.acquire() as conn:
            row = await mint_processing(
                conn,
                workflow="long-read-assembly",
                version=version,
                params={
                    "workflow": "long-read-assembly",
                    "version": version,
                    "assembler": "flye",
                    "tag": f"{suffix}-{tag}",
                },
            )
        return row["processing_idx"]

    minted_run, unminted_run = await _processing("minted"), await _processing("unminted")

    features = {name: await seed_bare_feature(postgres_pool) for name in ("lcg", "mag", "orphan")}
    genomes = {}
    for name in ("lcg", "mag"):
        genomes[name] = await postgres_pool.fetchval(
            "INSERT INTO qiita.genome (source, source_id, prep_sample_idx)"
            " VALUES ('qiita', $1, $2) RETURNING genome_idx",
            f"{suffix}-{name}",
            prep_sample_idx,
        )

    # The gate both human routes read. Completion is this value, never the presence
    # of membership rows — `20260819000001_assembly_sample.sql` says so on the column.
    await postgres_pool.executemany(
        "INSERT INTO qiita.assembly_sample (processing_idx, prep_sample_idx, state)"
        " VALUES ($1, $2, 'completed')",
        [(minted_run, prep_sample_idx), (unminted_run, prep_sample_idx)],
    )
    await postgres_pool.executemany(
        "INSERT INTO qiita.assembly_membership"
        " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx, genome_idx)"
        " VALUES ($1, $2, $3, $4, $5, $6)",
        [
            (prep_sample_idx, minted_run, KIND_LCG, "contig_1", features["lcg"], genomes["lcg"]),
            (prep_sample_idx, minted_run, KIND_MAG, "bin.1", features["mag"], genomes["mag"]),
            (prep_sample_idx, unminted_run, KIND_MAG, "bin.1", features["orphan"], None),
        ],
    )

    yield {
        "prep_sample_idx": prep_sample_idx,
        "minted_run": minted_run,
        "unminted_run": unminted_run,
        "pairs": {(features["lcg"], genomes["lcg"]), (features["mag"], genomes["mag"])},
        "genomes": genomes,
        "principal_idx": principal_idx,
    }

    await teardown_entity_graph(
        postgres_pool,
        study_idxs=[],
        biosample_idxs=[biosample_idx],
        prep_sample_idxs=[prep_sample_idx],
    )
    await postgres_pool.execute(
        "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])",
        sorted(features.values()),
    )
    await postgres_pool.execute(
        "DELETE FROM qiita.processing WHERE processing_idx = ANY($1::bigint[])",
        [minted_run, unminted_run],
    )
    await delete_principal(postgres_pool, principal_idx)


def _map_url(prep_sample_idx: int, processing_idx: int) -> str:
    return URL_ASSEMBLY_GENOME_MAP.format(
        prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )


def _map_parquet_url(prep_sample_idx: int, processing_idx: int) -> str:
    return URL_ASSEMBLY_GENOME_MAP_PARQUET.format(
        prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )


def _doget_url(prep_sample_idx: int, processing_idx: int) -> str:
    return URL_ASSEMBLY_RUN_DOGET.format(
        prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )


# ---------------------------------------------------------------------------
# The scope, and who holds it
# ---------------------------------------------------------------------------


def test_assembly_doget_is_human_only_and_on_every_human_ceiling():
    """The mirror of `ticket:doget`'s placement test, and the inverse result. This
    scope is on every human role ceiling and on NO service ceiling — so a worker
    keeps the work-ticket route and one data-plane surface never grows two
    validation paths, which is the whole argument `alignment:doget` makes and this
    one inherits."""
    from qiita_control_plane.auth.scopes import (
        ROLE_IMPLIED_SCOPES,
        SERVICE_ACCOUNT_SCOPE_CEILING,
    )

    assert Scope.ASSEMBLY_DOGET not in SERVICE_ACCOUNT_SCOPE_CEILING
    for role, ceiling in ROLE_IMPLIED_SCOPES.items():
        assert Scope.ASSEMBLY_DOGET in ceiling, f"{role} must imply assembly:doget"


# ---------------------------------------------------------------------------
# Auth matrix, and the order the ladder runs in
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("route", ["map", "doget"])
async def test_anonymous_401(ctx, run, route):
    url = (
        _map_url(run["prep_sample_idx"], run["minted_run"])
        if route == "map"
        else _doget_url(run["prep_sample_idx"], run["minted_run"])
    )
    resp = (
        await ctx["anon"].get(url)
        if route == "map"
        else await ctx["anon"].post(url, json={"table": ASSEMBLED_SEQUENCE_TABLE})
    )
    assert resp.status_code == 401, resp.text


async def test_a_user_with_no_access_to_the_sample_is_refused(ctx, run):
    """The sample carries no study link this user holds a tier on, so neither route
    serves it. The scope alone is not the boundary — every human ceiling implies
    `assembly:doget`, and the per-study check is what actually decides."""
    resp = await ctx["user"].post(
        _doget_url(run["prep_sample_idx"], run["minted_run"]),
        json={"table": ASSEMBLED_SEQUENCE_TABLE},
    )
    assert resp.status_code == 403, resp.text


async def test_access_is_checked_before_existence(ctx, run):
    """**The ladder is access-then-existence, inverting the alignment mint's.**

    There the 404 is about an `alignment_definition` — a global object whose
    existence tells a caller nothing about anyone's samples. Here the thing that may
    not exist is `(this sample, this run)`, so a 404 ahead of the access check would
    answer "was this sample assembled?" for a sample the caller may not read.

    Asserted on a run that does NOT exist for a sample the caller cannot read: the
    correct answer is the 403, and a 404 here would be the leak.
    """
    resp = await ctx["user"].get(_map_url(run["prep_sample_idx"], 10**9))
    assert resp.status_code == 403, resp.text


# ---------------------------------------------------------------------------
# The genome map
# ---------------------------------------------------------------------------


async def test_genome_map_returns_the_runs_pairs_scoped_to_that_run(ctx, run):
    """The map is one run's, not one sample's. The same sample has a second run in
    the fixture, and its contig is absent — which is the scoping the analytic
    depends on: a contig assembled by two runs is one `feature_idx` under two
    genomes, so an unscoped map would return both and double-count every read on
    it."""
    resp = await ctx["admin"].get(_map_url(run["prep_sample_idx"], run["minted_run"]))
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["prep_sample_idx"] == run["prep_sample_idx"]
    assert body["processing_idx"] == run["minted_run"]
    assert {(e["feature_idx"], e["genome_idx"]) for e in body["entries"]} == run["pairs"]
    assert body["count"] == len(run["pairs"])
    # Ordered, so a caller diffing two pulls of an unchanged run sees no churn.
    assert [e["feature_idx"] for e in body["entries"]] == sorted(
        e["feature_idx"] for e in body["entries"]
    )


async def test_genome_map_carries_the_genome_provenance(ctx, run):
    """`source` and `source_id` ship for the reason the reference map's do:
    `qiita.genome` is unique on the PAIR, so a consumer relabeling `genome_idx` to
    a public handle needs both to assert no collision. An assembled subject's source
    is `qiita`, which is also how a consumer tells the two arms' genomes apart."""
    resp = await ctx["admin"].get(_map_url(run["prep_sample_idx"], run["minted_run"]))
    assert {e["source"] for e in resp.json()["entries"]} == {"qiita"}
    assert all(e["source_id"] for e in resp.json()["entries"])


async def test_genome_map_404s_a_run_that_never_assembled(ctx, run):
    """An unknown processing_idx, an unknown sample, and a real pair that assembled
    nothing are deliberately one answer — there are no contigs to map. The client
    recipe reads this 404 as "no de novo arm for this sample" and degrades it to
    reference-only, which is why it must not be distinguishable from the others."""
    resp = await ctx["admin"].get(_map_url(run["prep_sample_idx"], 10**9))
    assert resp.status_code == 404, resp.text
    assert "no assembled contigs" in resp.json()["detail"]


async def test_genome_map_refuses_a_run_whose_memberships_are_not_all_minted(ctx, run):
    """422, not a short 200. The contigs with no `genome_idx` are simply absent from
    the map, and the absence does not read as missing rows downstream: the genomes
    they belong to keep their other contigs, so their length denominators come back
    short and their breadth of coverage comes back high — a plausible table, not an
    error. The refusal names the backfill that fixes it."""
    resp = await ctx["admin"].get(_map_url(run["prep_sample_idx"], run["unminted_run"]))
    assert resp.status_code == 422, resp.text
    assert "assembly-genome backfill" in resp.json()["detail"]


async def test_genome_map_refuses_over_its_cap_rather_than_truncating(ctx, run, monkeypatch):
    """413 naming the real size, and the response carries no `truncated` — a lookup
    table silently missing rows yields a WRONG feature table rather than a partial
    one. Same posture and the same shared cap as the reference map."""
    monkeypatch.setattr("qiita_control_plane.routes.assembly.GENOME_MAP_HARD_CAP", 1)
    resp = await ctx["admin"].get(_map_url(run["prep_sample_idx"], run["minted_run"]))
    assert resp.status_code == 413, resp.text
    assert str(len(run["pairs"])) in resp.json()["detail"]


async def test_genome_map_parquet_serves_the_same_pairs_uncapped(ctx, run, monkeypatch):
    """The Parquet form is the same rows, and unlike the JSON form it has no cap.

    The cap is patched to 1 so both routes answer the same run in one test: the
    JSON route refuses, the Parquet route serves the whole map. `ROWS_SQL` is
    shared text, so this asserts that sharing rather than re-deriving the pairs.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    monkeypatch.setattr("qiita_control_plane.routes.assembly.GENOME_MAP_HARD_CAP", 1)
    refused = await ctx["admin"].get(_map_url(run["prep_sample_idx"], run["minted_run"]))
    assert refused.status_code == 413, refused.text

    served = await ctx["admin"].get(_map_parquet_url(run["prep_sample_idx"], run["minted_run"]))
    assert served.status_code == 200, served.text
    table = pq.read_table(pa.BufferReader(pa.py_buffer(served.content)))
    assert (
        set(
            zip(
                table.column("feature_idx").to_pylist(),
                table.column("genome_idx").to_pylist(),
            )
        )
        == run["pairs"]
    )


async def test_genome_map_parquet_still_refuses_unminted_memberships(ctx, run):
    """ACCEPTANCE: the 422 gate runs ahead of the body on the Parquet route too.

    Dropping the cap does not drop the gate. A map short by a contig does not read
    as short downstream — it reads as a genome that covered more of a smaller
    length than it did — and no property of Parquet catches that, because the body
    is complete and correct for the rows that exist. Both forms run
    `_authorize_assembly_genome_map`, so the two cannot drift.
    """
    resp = await ctx["admin"].get(_map_parquet_url(run["prep_sample_idx"], run["unminted_run"]))
    assert resp.status_code == 422, resp.text
    assert "assembly-genome backfill" in resp.json()["detail"]


async def test_genome_map_parquet_404s_a_run_that_never_assembled(ctx, run):
    """Same answer as the JSON form: the client recipe reads this 404 as "no de
    novo arm for this prep_sample" and degrades to reference-only."""
    resp = await ctx["admin"].get(_map_parquet_url(run["prep_sample_idx"], 10**9))
    assert resp.status_code == 404, resp.text


async def test_genome_map_parquet_checks_access_before_existence(ctx, run):
    """The disclosure order the JSON twin pins, on the new route: a caller with no
    access to the prep_sample gets 403 for a run that does not exist, never a 404
    that would confirm what does."""
    resp = await ctx["user"].get(_map_parquet_url(run["prep_sample_idx"], 10**9))
    assert resp.status_code == 403, resp.text


# ---------------------------------------------------------------------------
# The genome quality
# ---------------------------------------------------------------------------


def _quality_url(prep_sample_idx: int, processing_idx: int) -> str:
    return URL_ASSEMBLY_GENOME_QUALITY_PARQUET.format(
        prep_sample_idx=prep_sample_idx, processing_idx=processing_idx
    )


@pytest.fixture
def bin_quality(monkeypatch):
    return fake_bin_quality(monkeypatch)


async def test_genome_quality_serves_each_genome_with_its_scores(ctx, run, bin_quality):
    """One row per MAG/LCG genome of the run, keyed by `genome_idx`, with the
    scores of the `bin_quality` row carrying that genome; the ticket names this run
    and prep_sample only."""
    ps = run["prep_sample_idx"]
    bin_quality["rows"] = [
        (ps, run["genomes"]["lcg"], 97.5, 0.5),
        (ps, run["genomes"]["mag"], 60.0, 12.0),
    ]
    resp = await ctx["admin"].get(_quality_url(ps, run["minted_run"]))
    assert resp.status_code == 200, resp.text
    table = pq.read_table(pa.BufferReader(pa.py_buffer(resp.content)))
    # The types `qiita feature-table build` stages these columns as.
    assert table.schema == pa.schema(
        [
            ("genome_idx", pa.int64()),
            ("completeness", pa.float64()),
            ("contamination", pa.float64()),
        ]
    )
    assert sorted(table.to_pylist(), key=lambda r: r["genome_idx"]) == sorted(
        [
            {"genome_idx": run["genomes"]["lcg"], "completeness": 97.5, "contamination": 0.5},
            {"genome_idx": run["genomes"]["mag"], "completeness": 60.0, "contamination": 12.0},
        ],
        key=lambda r: r["genome_idx"],
    )
    assert bin_quality["filters"] == [
        (BIN_QUALITY_TABLE, {"prep_sample_idx": [ps], "processing_idx": [run["minted_run"]]})
    ]


async def test_genome_quality_builds_its_parquet_off_the_event_loop(
    ctx, run, bin_quality, monkeypatch
):
    ps = run["prep_sample_idx"]
    bin_quality["rows"] = [
        (ps, run["genomes"]["lcg"], 97.5, 0.5),
        (ps, run["genomes"]["mag"], 60.0, 12.0),
    ]
    loop_thread = threading.get_ident()
    seen: list[int] = []

    def recording(table):
        seen.append(threading.get_ident())
        return genome_quality_parquet(table)

    monkeypatch.setattr("qiita_control_plane.routes.assembly.genome_quality_parquet", recording)
    resp = await ctx["admin"].get(_quality_url(ps, run["minted_run"]))
    assert resp.status_code == 200, resp.text
    assert seen and loop_thread not in seen


async def test_genome_quality_refuses_a_run_with_an_unscored_genome(ctx, run, bin_quality):
    """The MAG has a score and the LCG does not: 422, not a table one genome short."""
    ps = run["prep_sample_idx"]
    bin_quality["rows"] = [(ps, run["genomes"]["mag"], 60.0, 12.0)]
    resp = await ctx["admin"].get(_quality_url(ps, run["minted_run"]))
    assert resp.status_code == 422, resp.text
    assert "no usable CheckM score" in resp.json()["detail"]
    assert "backfill" not in resp.json()["detail"]


async def test_genome_quality_refuses_rows_loaded_without_a_genome_idx(ctx, run, bin_quality):
    """Rows loaded before `bin_quality` had `genome_idx` match no genome: 422, and the
    detail names the backfill that rewrites them."""
    ps = run["prep_sample_idx"]
    bin_quality["rows"] = [(ps, None, 97.5, 0.5), (ps, None, 60.0, 12.0)]
    resp = await ctx["admin"].get(_quality_url(ps, run["minted_run"]))
    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert "2 of the run's CheckM rows were loaded before each row recorded its genome" in detail
    assert "assembly-gene-call backfill on the host" in detail


async def test_genome_quality_runs_the_genome_map_gates_before_reading_the_lake(
    ctx, run, bin_quality
):
    """403 without access, 422 on unminted memberships, 404 on a run that never
    assembled, each before any `bin_quality` ticket is signed."""
    ps = run["prep_sample_idx"]
    no_access = await ctx["user"].get(_quality_url(ps, run["minted_run"]))
    unminted = await ctx["admin"].get(_quality_url(ps, run["unminted_run"]))
    missing = await ctx["admin"].get(_quality_url(ps, 10**9))
    assert no_access.status_code == 403, no_access.text
    assert unminted.status_code == 422, unminted.text
    assert "assembly-genome backfill" in unminted.json()["detail"]
    assert missing.status_code == 404, missing.text
    assert bin_quality["filters"] == []


async def test_genome_quality_answers_502_when_the_data_plane_read_fails(ctx, run, bin_quality):
    bin_quality["error"] = flight.FlightUnavailableError("data plane down")
    resp = await ctx["admin"].get(_quality_url(run["prep_sample_idx"], run["minted_run"]))
    assert resp.status_code == 502, resp.text
    assert "data plane down" in resp.json()["detail"]


# ---------------------------------------------------------------------------
# The placements
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def placements(postgres_pool, run, monkeypatch):
    """A reference, and placements of the minted run minted as the runner mints them:
    the current settings on build 7001 at cap fraction 0.25 (`current`), and beside it
    one at another cap fraction, one on another build, one with an older krepp and one
    with an older JEST version; behind a faked data-plane read."""
    from qiita_common.placement_constants import (
        JEST_VERSION_BINDING,
        PLACEMENT_PROCESSING_VERSION,
        PLACEMENT_PROCESSING_WORKFLOW,
    )

    from qiita_control_plane.runner import placement_processing_params

    state = fake_placement(monkeypatch)
    state["build"] = 7001
    reference_idx = await seed_bare_reference(
        postgres_pool, label="placement", created_by_idx=run["principal_idx"]
    )
    minted = {}
    for name, build, krepp, cap, jest in (
        ("current", 7001, state["krepp"], 0.25, None),
        ("other_cap", 7001, state["krepp"], 0.5, None),
        ("other_build", 7002, state["krepp"], 0.25, None),
        ("older_krepp", 7001, "older-krepp", 0.25, None),
        ("older_jest", 7001, state["krepp"], 0.25, "0.0.1"),
    ):
        params = placement_processing_params(
            assembly_processing_idx=run["minted_run"],
            reference_index_idx=build,
            placer_version=krepp,
            cap_fraction=cap,
        )
        if jest is not None:
            params[JEST_VERSION_BINDING] = jest
        async with postgres_pool.acquire() as conn:
            row = await mint_processing(
                conn,
                workflow=PLACEMENT_PROCESSING_WORKFLOW,
                version=PLACEMENT_PROCESSING_VERSION,
                params=params,
            )
        minted[name] = row["processing_idx"]
    hashes = {
        r["processing_idx"]: bytes(r["params_hash"]).hex()
        for r in await postgres_pool.fetch(
            "SELECT processing_idx, params_hash FROM qiita.processing"
            " WHERE processing_idx = ANY($1::bigint[])",
            list(minted.values()),
        )
    }
    yield {"state": state, "idx": minted, "hash": hashes, "reference_idx": reference_idx}
    await postgres_pool.execute(
        "DELETE FROM qiita.processing WHERE processing_idx = ANY($1::bigint[])",
        list(minted.values()),
    )
    await postgres_pool.execute(
        "DELETE FROM qiita.reference WHERE reference_idx = $1", reference_idx
    )


def _placement_url(processing_idx: int) -> str:
    return URL_ASSEMBLY_PLACEMENT_PARQUET.format(processing_idx=processing_idx)


def _placement_body(run, placements, **overrides) -> dict:
    return {
        "reference_idx": placements["reference_idx"],
        "prep_sample_idx": [run["prep_sample_idx"]],
        "cap_fraction": 0.25,
    } | overrides


def _placement_answer(resp) -> tuple[pa.Table, dict]:
    """The answer's rows, and its metadata decoded: the params_hash, the stale
    prep_samples and the count of placements under other settings."""
    table = pq.read_table(pa.BufferReader(pa.py_buffer(resp.content)))
    meta = table.schema.metadata
    return table, {
        "params_hash": meta[PLACEMENT_METADATA_PARAMS_HASH].decode(),
        "stale": json.loads(meta[PLACEMENT_METADATA_STALE_PREP_SAMPLES]),
        "unplaced": json.loads(meta[PLACEMENT_METADATA_UNPLACED_PREP_SAMPLES]),
        "other_settings": int(meta[PLACEMENT_METADATA_OTHER_SETTINGS]),
    }


async def test_placement_serves_the_current_placements_candidates(ctx, run, placements):
    """Every candidate of the placement that the current settings mint at the asked cap
    fraction, named by its params_hash; the ticket names that placement alone and the
    cohort. The metadata names it and counts the four others."""
    ps, state, idx = run["prep_sample_idx"], placements["state"], placements["idx"]
    lcg, mag = run["genomes"]["lcg"], run["genomes"]["mag"]
    state["rows"] = [
        (ps, idx["current"], lcg, 11, 0.9, 0.1, 0.2),
        (ps, idx["current"], mag, 12, 1.0, 0.3, 0.4),
        (ps, idx["other_cap"], mag, 13, 1.0, 0.3, 0.4),
    ]
    resp = await ctx["admin"].post(
        _placement_url(run["minted_run"]), json=_placement_body(run, placements)
    )
    assert resp.status_code == 200, resp.text
    table, meta = _placement_answer(resp)
    current_hash = placements["hash"][idx["current"]]
    assert table.column_names == list(DENOVO_PLACEMENT_COLUMNS)
    assert table.to_pylist() == [
        {
            "prep_sample_idx": ps,
            "genome_idx": lcg,
            "edge_num": 11,
            "like_weight_ratio": 0.9,
            "distal_length": 0.1,
            "pendant_length": 0.2,
            "placement_params_hash": current_hash,
        },
        {
            "prep_sample_idx": ps,
            "genome_idx": mag,
            "edge_num": 12,
            "like_weight_ratio": 1.0,
            "distal_length": 0.3,
            "pendant_length": 0.4,
            "placement_params_hash": current_hash,
        },
    ]
    assert meta == {
        "params_hash": current_hash,
        "stale": [],
        "unplaced": [],
        "other_settings": 4,
    }
    assert state["filters"] == [
        (
            PLACEMENT_GENOME_CANDIDATE_TABLE,
            {"processing_idx": [idx["current"]], "prep_sample_idx": [ps]},
        )
    ]


@pytest.mark.parametrize("no_placement", ["no active build", "no placement on the build"])
async def test_placement_without_a_current_placement_says_so_without_reading_the_lake(
    ctx, run, placements, no_placement
):
    """No rows, an empty params_hash, and every placement of the assembly processing
    counted as under other settings."""
    state = placements["state"]
    state["build"] = None if no_placement == "no active build" else 7999
    resp = await ctx["admin"].post(
        _placement_url(run["minted_run"]), json=_placement_body(run, placements)
    )
    assert resp.status_code == 200, resp.text
    table, meta = _placement_answer(resp)
    assert table.num_rows == 0
    assert meta == {"params_hash": "", "stale": [], "unplaced": [], "other_settings": 5}
    assert state["filters"] == []


async def test_placement_does_not_read_a_deprecated_current_placement(
    ctx, run, placements, postgres_pool
):
    """The placement that the current settings mint, once deprecated, is not read: an
    empty params_hash, no data-plane read, and the four other placements counted
    without it."""
    state, idx = placements["state"], placements["idx"]
    await transition_processing_status(
        postgres_pool,
        processing_idx=idx["current"],
        status=ProcessingStatus.DEPRECATED,
        reason="test",
        superseded_by=None,
        principal_idx=run["principal_idx"],
    )
    resp = await ctx["admin"].post(
        _placement_url(run["minted_run"]), json=_placement_body(run, placements)
    )
    assert resp.status_code == 200, resp.text
    table, meta = _placement_answer(resp)
    assert table.num_rows == 0
    assert meta == {"params_hash": "", "stale": [], "unplaced": [], "other_settings": 4}
    assert state["filters"] == []


async def test_placement_names_the_cohorts_stale_and_unplaced_runs(ctx, run, placements):
    """A run of the cohort placed over an earlier membership is named stale in the
    metadata. Control: a stale run of a placement under other settings is not asked
    for, so the prep_sample is named as having no run of the current placement."""
    ps, state, idx = run["prep_sample_idx"], placements["state"], placements["idx"]
    state["stale"] = [(ps, idx["current"]), (ps, idx["older_krepp"])]
    resp = await ctx["admin"].post(
        _placement_url(run["minted_run"]), json=_placement_body(run, placements)
    )
    assert resp.status_code == 200, resp.text
    table, meta = _placement_answer(resp)
    assert table.num_rows == 0
    assert (meta["stale"], meta["unplaced"]) == ([ps], [])
    state["stale"] = [(ps, idx["older_krepp"])]
    _, control = _placement_answer(
        await ctx["admin"].post(
            _placement_url(run["minted_run"]), json=_placement_body(run, placements)
        )
    )
    # The current placement has no run of the prep_sample: unplaced, not stale.
    assert (control["stale"], control["unplaced"]) == ([], [ps])


async def test_placement_a_current_run_with_no_candidate_is_not_unplaced(ctx, run, placements):
    """A run of the current placement that placed no genome has no row and is neither
    stale nor unplaced: its genomes have no placement, which the build counts rather
    than refuses."""
    ps, state, idx = run["prep_sample_idx"], placements["state"], placements["idx"]
    state["runs"] = [(ps, idx["current"])]
    resp = await ctx["admin"].post(
        _placement_url(run["minted_run"]), json=_placement_body(run, placements)
    )
    assert resp.status_code == 200, resp.text
    table, meta = _placement_answer(resp)
    assert table.num_rows == 0
    assert (meta["stale"], meta["unplaced"]) == ([], [])


async def test_placement_reads_the_asked_cap_fraction(ctx, run, placements):
    state, idx = placements["state"], placements["idx"]
    resp = await ctx["admin"].post(
        _placement_url(run["minted_run"]), json=_placement_body(run, placements, cap_fraction=0.5)
    )
    assert resp.status_code == 200, resp.text
    assert _placement_answer(resp)[1]["params_hash"] == placements["hash"][idx["other_cap"]]
    assert state["filters"][-1][1]["processing_idx"] == [idx["other_cap"]]


@pytest.mark.parametrize("cap_fraction", [0, 1.5])
async def test_placement_refuses_a_cap_fraction_outside_the_range(
    ctx, run, placements, cap_fraction
):
    resp = await ctx["admin"].post(
        _placement_url(run["minted_run"]),
        json=_placement_body(run, placements, cap_fraction=cap_fraction),
    )
    assert resp.status_code == 422, resp.text
    assert placements["state"]["filters"] == []


async def test_placement_runs_its_gates_before_reading_the_lake(ctx, run, placements):
    """403 without access, even for an unknown reference; then 404 on an unknown
    reference, 422 naming a placement as the assembly, 404 on a run that never
    assembled; each before any data-plane read."""
    state = placements["state"]
    body = _placement_body(run, placements)
    unknown = {**body, "reference_idx": 10**9}
    no_access = await ctx["user"].post(_placement_url(run["minted_run"]), json=body)
    no_access_unknown = await ctx["user"].post(_placement_url(run["minted_run"]), json=unknown)
    unknown_ref = await ctx["admin"].post(_placement_url(run["minted_run"]), json=unknown)
    placement = await ctx["admin"].post(_placement_url(placements["idx"]["current"]), json=body)
    missing = await ctx["admin"].post(_placement_url(10**9), json=body)
    assert no_access.status_code == 403, no_access.text
    assert no_access_unknown.status_code == 403, no_access_unknown.text
    assert unknown_ref.status_code == 404, unknown_ref.text
    assert unknown_ref.json()["detail"] == REFERENCE_NOT_FOUND_DETAIL
    assert placement.status_code == 422, placement.text
    assert "is a placement" in placement.json()["detail"]
    assert missing.status_code == 404, missing.text
    assert state["filters"] == []


def _candidate_answer(*, edge_num: pa.Array, run_status: str) -> pa.Table:
    """One candidate row in `PLACEMENT_GENOME_CANDIDATE_COLUMNS`, with `edge_num` and
    `run_status` as given."""
    return pa.table(
        {
            "prep_sample_idx": pa.array([1], pa.int64()),
            "processing_idx": pa.array([2], pa.int64()),
            "genome_idx": pa.array([3], pa.int64()),
            "edge_num": edge_num,
            "like_weight_ratio": pa.array([1.0], pa.float64()),
            "distal_length": pa.array([0.1], pa.float64()),
            "pendant_length": pa.array([0.2], pa.float64()),
            "run_status": pa.array([run_status], pa.string()),
        }
    )


@pytest.mark.parametrize(
    "failure",
    [
        "the read fails",
        "the answer has other columns",
        "a column has another type",
        "a run_status is none of the three",
    ],
    ids=["error", "columns", "types", "status"],
)
async def test_placement_answers_502_when_the_data_plane_read_fails(
    ctx, run, placements, monkeypatch, failure
):
    from qiita_control_plane import denovo_placement

    answers = {
        "the answer has other columns": (pa.table({"x": [1]}), "answered columns ['x']"),
        "a column has another type": (
            _candidate_answer(edge_num=pa.array(["7"], pa.string()), run_status="current"),
            "answered column types {'edge_num': 'string'}",
        ),
        "a run_status is none of the three": (
            _candidate_answer(edge_num=pa.array([7], pa.int64()), run_status="superseded"),
            "answered run_status ['superseded']",
        ),
    }
    if failure == "the read fails":
        placements["state"]["error"] = flight.FlightUnavailableError("data plane down")
        expected = "data plane down"
    else:
        answer, expected = answers[failure]
        monkeypatch.setattr(denovo_placement, "do_get_placement", lambda url, ticket: answer)
    resp = await ctx["admin"].post(
        _placement_url(run["minted_run"]), json=_placement_body(run, placements)
    )
    assert resp.status_code == 502, resp.text
    assert expected in resp.json()["detail"]


# ---------------------------------------------------------------------------
# The human DoGet mint
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("table", [ASSEMBLED_SEQUENCE_TABLE, ASSEMBLED_SEQUENCE_CHUNKS_TABLE])
async def test_run_doget_signs_the_pair_for_either_surface(ctx, run, table):
    """The signed filter is the run and nothing else, on both surfaces — identical
    to what the service-account route signs, because the two routes differ in
    authorization and in nothing about what a ticket returns."""
    resp = await ctx["admin"].post(
        _doget_url(run["prep_sample_idx"], run["minted_run"]), json={"table": table}
    )
    assert resp.status_code == 201, resp.text
    payload = _decode_ticket_payload(resp.json()["ticket"])
    assert payload["table"] == table
    assert payload["filter"] == {
        "prep_sample_idx": [run["prep_sample_idx"]],
        "processing_idx": [run["minted_run"]],
    }


async def test_run_doget_body_cannot_name_a_second_run(ctx, run):
    """The run is in the PATH, so the body has one field. `extra="forbid"` is what
    keeps a caller from naming a different pair alongside the authorized one."""
    resp = await ctx["admin"].post(
        _doget_url(run["prep_sample_idx"], run["minted_run"]),
        json={"table": ASSEMBLED_SEQUENCE_TABLE, "prep_sample_idx": 1},
    )
    assert resp.status_code == 422, resp.text


async def test_run_doget_refuses_a_table_outside_the_two_surfaces(ctx, run):
    """The closed set is the service route's, shared through `_sign_assembly_ticket`
    — one definition, so a table this route admits and that one refuses is not
    expressible."""
    resp = await ctx["admin"].post(
        _doget_url(run["prep_sample_idx"], run["minted_run"]), json={"table": "read_masked"}
    )
    assert resp.status_code == 422, resp.text


async def test_run_doget_404s_a_run_that_never_assembled(ctx, run):
    resp = await ctx["admin"].post(
        _doget_url(run["prep_sample_idx"], 10**9), json={"table": ASSEMBLED_SEQUENCE_TABLE}
    )
    assert resp.status_code == 404, resp.text


# ---------------------------------------------------------------------------
# The gate: completion is `assembly_sample.state`, not the presence of rows
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("route", ["map", "doget"])
@pytest.mark.parametrize("state", ["pending", "invalidated"])
async def test_neither_route_serves_a_run_that_is_not_completed(
    ctx, run, postgres_pool, route, state
):
    """**Membership rows exist for this run and both routes still refuse.** The
    assembly tail writes membership across several workflow entries, so their
    presence never means the run finished — the schema states that on the column
    itself, and these two reads are the ones that most need it: they feed the
    client-side combined table, whose server-side counterpart refuses exactly these
    states at submit. A `pending` run would give a table that changes underneath the
    caller; an `invalidated` one would carry withdrawn contigs into a published
    result.

    409, not 404: the run exists and the caller may read it, and the reason they are
    being refused is a state a person or a running job can change. Collapsing it into
    the 404 would make it indistinguishable from "assembled nothing", which the
    client treats as a reason to proceed reference-only.
    """
    invalidation = (
        ", invalidated_at = now(), invalidated_by_idx ="
        " (SELECT created_by_idx FROM qiita.prep_sample WHERE idx = $2)"
        ", invalidation_reason = 'seeded withdrawal'"
        if state == "invalidated"
        else ""
    )
    await postgres_pool.execute(
        f"UPDATE qiita.assembly_sample SET state = $3{invalidation}"
        " WHERE processing_idx = $1 AND prep_sample_idx = $2",
        run["minted_run"],
        run["prep_sample_idx"],
        state,
    )
    url = (
        _map_url(run["prep_sample_idx"], run["minted_run"])
        if route == "map"
        else _doget_url(run["prep_sample_idx"], run["minted_run"])
    )
    resp = (
        await ctx["admin"].get(url)
        if route == "map"
        else await ctx["admin"].post(url, json={"table": ASSEMBLED_SEQUENCE_TABLE})
    )
    assert resp.status_code == 409, resp.text
    assert state in resp.json()["detail"]


@pytest.mark.parametrize("route", ["map", "doget"])
async def test_a_run_that_assembled_nothing_stays_a_404(ctx, run, postgres_pool, route):
    """`no_data` keeps the 404, so the client's graceful path is unchanged: it reads
    that status as "no de novo arm for this prep_sample" and builds reference-only.
    Were it a 409 the whole combined build would fail on a run that legitimately
    produced nothing."""
    await postgres_pool.execute(
        "UPDATE qiita.assembly_sample SET state = 'no_data'"
        " WHERE processing_idx = $1 AND prep_sample_idx = $2",
        run["minted_run"],
        run["prep_sample_idx"],
    )
    url = (
        _map_url(run["prep_sample_idx"], run["minted_run"])
        if route == "map"
        else _doget_url(run["prep_sample_idx"], run["minted_run"])
    )
    resp = (
        await ctx["admin"].get(url)
        if route == "map"
        else await ctx["admin"].post(url, json={"table": ASSEMBLED_SEQUENCE_TABLE})
    )
    assert resp.status_code == 404, resp.text

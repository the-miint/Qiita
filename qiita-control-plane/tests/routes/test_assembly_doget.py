"""Route tests for POST /assembly/ticket/doget.

Signs an Ed25519 Flight DoGet ticket for the contig sequences ONE assembly run —
a `(prep_sample_idx, processing_idx)` pair — produced, on the data plane's
`assembled_sequence` / `assembled_sequence_chunks` tables. Service-account-only
(Scope.TICKET_DOGET), same as the alignment doget route.

The signed pair IS the scope: the data plane resolves the run's contigs from the
lake's own `assembly_membership`. So what these tests pin is that the ticket
carries the pair and NOTHING else — no feature list, and no body field that could
add one. Which contigs that pair reaches is pinned where it is resolved, against
a real DuckLake, in `tests/integration/test_doget.py`.
"""

import base64
import json
import secrets
import struct
import uuid

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_ASSEMBLY_DOGET, URL_REFERENCE_DOGET
from qiita_common.assembly_constants import (
    ASSEMBLED_SEQUENCE_CHUNKS_TABLE,
    ASSEMBLED_SEQUENCE_TABLE,
    ASSEMBLY_MEMBERSHIP_TABLE,
    BIN_QUALITY_TABLE,
    KIND_LCG,
    KIND_MAG,
)
from qiita_common.auth_constants import Scope, TokenOrigin
from qiita_common.placement_constants import PLACEMENT_GENOME_CANDIDATE_TABLE

from qiita_control_plane.auth.token import mint_api_token
from qiita_control_plane.repositories.processing import mint_processing
from qiita_control_plane.routes.assembly import ASSEMBLY_DOGET_TABLES
from qiita_control_plane.testing.db_seeds import (
    seed_bare_feature,
    seed_biosample_with_sequenced_prep_sample,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import delete_principal, teardown_entity_graph

pytestmark = pytest.mark.db

# Ed25519 signing seed the test app signs tickets with; the test decodes the
# payload (not the signature) so any 32-byte value works.
_TEST_SEED = b"\x00" * 32


def _decode_ticket_payload(ticket_b64: str) -> dict:
    """Parse the JSON payload out of a base64 signed Flight ticket.

    Wire format: <1B version><4B payload_len><payload><64B Ed25519 signature><8B expiry>.
    """
    raw = base64.b64decode(ticket_b64)
    payload_len = struct.unpack(">I", raw[1:5])[0]
    return json.loads(raw[5 : 5 + payload_len])


@pytest_asyncio.fixture
async def ctx(postgres_pool, regular_user_session, compute_worker_service_account):
    """Route-test context: anon + regular-user + compute-SA AsyncClients."""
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
            headers={"Authorization": f"Bearer {compute_worker_service_account['token']}"},
        ) as sa,
    ):
        yield {"pool": postgres_pool, "anon": anon, "user": user, "sa": sa}


@pytest_asyncio.fixture
async def sa_no_scope_client(postgres_pool, compute_worker_service_account):
    """An SA token carrying a scope that is NOT ticket:doget, to exercise the
    require_scope 403 path."""
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=compute_worker_service_account["principal_idx"],
        label=f"sa-no-assembly-doget-{secrets.token_hex(4)}",
        scopes=[Scope.FEATURE_MINT],
        origin=TokenOrigin.SERVICE,
    )
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {plaintext}"},
    ) as client:
        yield client


@pytest_asyncio.fixture
async def env(postgres_pool):
    """Two samples x two assembly runs, so each half of the pair discriminates.

    `qiita.assembly_membership` FKs prep_sample, processing and feature, so none
    of the three can be invented. Three runs exist — (A, a), (A, b), (B, a) — so
    the route's existence gate cannot be satisfied by a neighbor agreeing on
    only one half of the key, and the ticket it signs cannot silently drop
    either half.

    Which CONTIGS a run reaches is not a property of this layer any more; the
    data plane resolves it from the lake's own `assembly_membership`, and the
    fixture that discriminates it (a contig two runs share, a contig no run
    claims, a contig two bins of one run claim) lives with that resolution in
    `tests/integration/test_doget.py`.
    """
    suffix = secrets.token_hex(4)
    principal_idx = await seed_user_principal(
        postgres_pool, prefix="assembly-doget-test", suffix=suffix
    )
    bs_a, ps_a = await seed_biosample_with_sequenced_prep_sample(
        postgres_pool, owner_idx=principal_idx
    )
    bs_b, ps_b = await seed_biosample_with_sequenced_prep_sample(
        postgres_pool, owner_idx=principal_idx
    )

    features = {
        name: await seed_bare_feature(postgres_pool)
        for name in ("lcg", "mag", "other_run", "other_sample")
    }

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

    proc_a, proc_b = await _processing("a"), await _processing("b")

    await postgres_pool.executemany(
        "INSERT INTO qiita.assembly_membership"
        " (prep_sample_idx, processing_idx, kind, bin_id, feature_idx)"
        " VALUES ($1, $2, $3, $4, $5)",
        [
            (ps_a, proc_a, KIND_LCG, "contig_1", features["lcg"]),
            (ps_a, proc_a, KIND_MAG, "bin.1", features["mag"]),
            (ps_a, proc_b, KIND_MAG, "bin.1", features["other_run"]),
            (ps_b, proc_a, KIND_MAG, "bin.1", features["other_sample"]),
        ],
    )

    yield {
        "prep_sample_a": ps_a,
        "prep_sample_b": ps_b,
        "processing_a": proc_a,
        "processing_b": proc_b,
        **features,
    }

    await teardown_entity_graph(
        postgres_pool,
        study_idxs=[],
        biosample_idxs=[bs_a, bs_b],
        prep_sample_idxs=[ps_a, ps_b],
    )
    await postgres_pool.execute(
        "DELETE FROM qiita.feature WHERE feature_idx = ANY($1::bigint[])",
        sorted(features.values()),
    )
    await postgres_pool.execute(
        "DELETE FROM qiita.processing WHERE processing_idx = ANY($1::bigint[])", [proc_a, proc_b]
    )
    await delete_principal(postgres_pool, principal_idx)


def _body(
    env,
    *,
    table=ASSEMBLED_SEQUENCE_CHUNKS_TABLE,
    sample="prep_sample_a",
    run="processing_a",
):
    return {
        "prep_sample_idx": env[sample],
        "processing_idx": env[run],
        "table": table,
    }


# ---------------------------------------------------------------------------
# Auth matrix
# ---------------------------------------------------------------------------


async def test_assembly_doget_anonymous_401(ctx, env):
    resp = await ctx["anon"].post(URL_ASSEMBLY_DOGET, json=_body(env))
    assert resp.status_code == 401, resp.text


async def test_assembly_doget_human_user_403(ctx, env, postgres_pool, regular_user_session):
    """Humans can't mint even carrying the scope — require_service rejects the
    HumanUser before require_scope runs. `ticket:doget` is on no human role
    ceiling either, so a real PAT could not carry it in the first place."""
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=regular_user_session["principal_idx"],
        label=f"human-assembly-doget-{secrets.token_hex(4)}",
        scopes=[Scope.SELF_PROFILE, Scope.TICKET_DOGET],
        origin=TokenOrigin.CLI,
    )
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {plaintext}"},
    ) as human:
        resp = await human.post(URL_ASSEMBLY_DOGET, json=_body(env))
    assert resp.status_code == 403, resp.text
    assert "service accounts" in resp.json()["detail"]


async def test_assembly_doget_sa_without_scope_403(sa_no_scope_client, env):
    resp = await sa_no_scope_client.post(URL_ASSEMBLY_DOGET, json=_body(env))
    assert resp.status_code == 403, resp.text
    assert "ticket:doget" in resp.json()["detail"]


async def test_ticket_doget_is_service_only_and_on_no_human_ceiling():
    """The scope this route reuses is worker-only, which is what bounds who gains
    contig read-back: a human PAT cannot be minted carrying it at all."""
    from qiita_control_plane.auth.scopes import (
        ROLE_IMPLIED_SCOPES,
        SERVICE_ACCOUNT_SCOPE_CEILING,
    )

    assert Scope.TICKET_DOGET in SERVICE_ACCOUNT_SCOPE_CEILING
    for role, ceiling in ROLE_IMPLIED_SCOPES.items():
        assert Scope.TICKET_DOGET not in ceiling, f"{role} must not imply ticket:doget"


# ---------------------------------------------------------------------------
# The signed scope — the run, and nothing but the run
# ---------------------------------------------------------------------------


async def test_doget_signs_the_run_pair_and_no_contig(ctx, env):
    """Both identifiers ride the ticket, each single-valued, and no third column
    does. The data plane refuses a `feature_idx` on these tables, so a ticket
    naming a contig is not just unsigned here — it is unserveable there."""
    resp = await ctx["sa"].post(URL_ASSEMBLY_DOGET, json=_body(env))
    assert resp.status_code == 201, resp.text
    payload = _decode_ticket_payload(resp.json()["ticket"])

    assert payload["table"] == ASSEMBLED_SEQUENCE_CHUNKS_TABLE
    assert payload["filter"] == {
        "prep_sample_idx": [env["prep_sample_a"]],
        "processing_idx": [env["processing_a"]],
    }
    assert "members" not in payload and "columns" not in payload


@pytest.mark.parametrize(
    ("sample", "run"),
    [
        pytest.param("prep_sample_a", "processing_b", id="same-sample-other-run"),
        pytest.param("prep_sample_b", "processing_a", id="same-run-other-sample"),
    ],
)
async def test_doget_signs_the_pair_it_was_given(ctx, env, sample, run):
    """Neither identifier is dropped or defaulted: the ticket for a neighboring
    run differs from the one above in exactly the component the body changed."""
    resp = await ctx["sa"].post(URL_ASSEMBLY_DOGET, json=_body(env, sample=sample, run=run))
    assert resp.status_code == 201, resp.text
    payload = _decode_ticket_payload(resp.json()["ticket"])
    assert payload["filter"] == {
        "prep_sample_idx": [env[sample]],
        "processing_idx": [env[run]],
    }


async def test_doget_signs_the_same_scope_for_both_surfaces(ctx, env):
    """`assembled_sequence` and `assembled_sequence_chunks` differ only in what a
    row carries; the scope is the same run."""
    chunks = _decode_ticket_payload(
        (await ctx["sa"].post(URL_ASSEMBLY_DOGET, json=_body(env))).json()["ticket"]
    )
    flat = _decode_ticket_payload(
        (
            await ctx["sa"].post(
                URL_ASSEMBLY_DOGET, json=_body(env, table=ASSEMBLED_SEQUENCE_TABLE)
            )
        ).json()["ticket"]
    )
    assert flat["table"] == ASSEMBLED_SEQUENCE_TABLE
    assert flat["filter"] == chunks["filter"]


# ---------------------------------------------------------------------------
# Refusals
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("missing", ["sample", "run"])
async def test_doget_pair_with_no_contigs_404(ctx, env, missing):
    """A pair no assembly_membership row names is a 404, never a ticket. An
    unknown identifier and a real one that simply never assembled are the same
    answer.

    Both halves of the key are exercised because the OTHER half stays real: the
    gate must not admit `(sample A, no such run)` on the strength of sample A's
    other run, nor `(no such sample, run a)` on the strength of run a's other
    sample."""
    body = _body(env)
    body["prep_sample_idx" if missing == "sample" else "processing_idx"] = 2_000_000_000
    resp = await ctx["sa"].post(URL_ASSEMBLY_DOGET, json=body)
    assert resp.status_code == 404, resp.text
    assert "no assembled contigs" in resp.json()["detail"]


@pytest.mark.parametrize(
    "table",
    [
        ASSEMBLY_MEMBERSHIP_TABLE,
        BIN_QUALITY_TABLE,
        "reference_sequences",
        "read_masked",
        "",
        "assembled",
    ],
)
async def test_doget_table_outside_the_two_surfaces_422(ctx, env, table):
    """Only the two sequence surfaces. `assembly_membership` and `bin_quality` are
    signed by the human run mint only; the reference / read surfaces have their own
    routes and their own scope rules."""
    resp = await ctx["sa"].post(URL_ASSEMBLY_DOGET, json=_body(env, table=table))
    assert resp.status_code == 422, resp.text


@pytest.mark.parametrize(
    "mutate",
    [
        pytest.param({"prep_sample_idx": 0}, id="prep-sample-not-positive"),
        pytest.param({"processing_idx": 0}, id="processing-not-positive"),
        pytest.param({"prep_sample_idx": -1}, id="prep-sample-negative"),
        pytest.param({"feature_idx": [1, 2]}, id="smuggled-feature-idx"),
        pytest.param({"filter": {"feature_idx": [1]}}, id="smuggled-filter"),
        pytest.param({"columns": ["feature_idx"]}, id="smuggled-columns"),
    ],
)
async def test_doget_bad_body_422(ctx, env, mutate):
    """`extra="forbid"` is what keeps the caller out of the ticket's scope: there
    is no body field that reaches the filter, so a caller cannot widen (or
    narrow) what the control plane resolved."""
    resp = await ctx["sa"].post(URL_ASSEMBLY_DOGET, json=_body(env) | mutate)
    assert resp.status_code == 422, resp.text


@pytest.mark.parametrize("drop", ["prep_sample_idx", "processing_idx", "table"])
async def test_doget_missing_field_422(ctx, env, drop):
    body = _body(env)
    del body[drop]
    resp = await ctx["sa"].post(URL_ASSEMBLY_DOGET, json=body)
    assert resp.status_code == 422, resp.text


# ---------------------------------------------------------------------------
# CP-side allowlist consistency
# ---------------------------------------------------------------------------


async def test_doget_assembly_surfaces_in_cp_allowlist():
    """Both tables the route signs must be in the CP-side DoGet allowlist that
    mirrors the data plane's ALLOWED_TABLES.

    `bin_quality` and `assembly_membership` are on that allowlist and not on this
    route's: the data plane serves them, and the human run mint signs them for one
    run (the feature-table resolver also signs `bin_quality` in-process). Asserting
    both halves here is what makes the second one deliberate rather than an
    omission."""
    from qiita_control_plane.routes.assembly import ASSEMBLY_RUN_DOGET_TABLES
    from qiita_control_plane.routes.reference import _DOGET_ALLOWED_TABLES

    assert ASSEMBLED_SEQUENCE_TABLE in _DOGET_ALLOWED_TABLES
    assert ASSEMBLED_SEQUENCE_CHUNKS_TABLE in _DOGET_ALLOWED_TABLES
    for run_only in (BIN_QUALITY_TABLE, ASSEMBLY_MEMBERSHIP_TABLE):
        assert run_only in _DOGET_ALLOWED_TABLES
        assert run_only not in ASSEMBLY_DOGET_TABLES
        assert run_only in ASSEMBLY_RUN_DOGET_TABLES


async def test_doget_assembly_not_signable_via_reference_route():
    """The assembly surfaces are served only by this route, scoped to one run —
    never by the reference route with a reference_idx filter."""
    from qiita_control_plane.routes.reference import _REFERENCE_DOGET_TABLES

    assert ASSEMBLED_SEQUENCE_TABLE not in _REFERENCE_DOGET_TABLES
    assert ASSEMBLED_SEQUENCE_CHUNKS_TABLE not in _REFERENCE_DOGET_TABLES


async def test_doget_bin_quality_not_signable_via_reference_route():
    """`bin_quality` is on `_DOGET_ALLOWED_TABLES` and signable only through the
    human assembly run mint, scoped to one run: `_REFERENCE_DOGET_TABLES` is derived
    by SUBTRACTION from that allowlist, so a table added to the superset and
    forgotten in the subtraction becomes signable through the generic reference
    route by default, with no run scope. That default is what this pins."""
    from qiita_control_plane.routes.reference import _REFERENCE_DOGET_TABLES

    assert BIN_QUALITY_TABLE not in _REFERENCE_DOGET_TABLES
    assert ASSEMBLY_MEMBERSHIP_TABLE not in _REFERENCE_DOGET_TABLES


async def test_doget_placement_candidate_not_signable_via_reference_route():
    """`placement_genome_candidate` is on `_DOGET_ALLOWED_TABLES` for the assembly
    placement route, which signs it in-process; the subtraction keeps it off the
    reference route."""
    from qiita_control_plane.routes.reference import (
        _DOGET_ALLOWED_TABLES,
        _REFERENCE_DOGET_TABLES,
    )

    assert PLACEMENT_GENOME_CANDIDATE_TABLE in _DOGET_ALLOWED_TABLES
    assert PLACEMENT_GENOME_CANDIDATE_TABLE not in _REFERENCE_DOGET_TABLES


@pytest.mark.parametrize(
    "table",
    [
        ASSEMBLED_SEQUENCE_TABLE,
        ASSEMBLED_SEQUENCE_CHUNKS_TABLE,
        BIN_QUALITY_TABLE,
        ASSEMBLY_MEMBERSHIP_TABLE,
        PLACEMENT_GENOME_CANDIDATE_TABLE,
    ],
)
async def test_doget_assembly_rejected_by_reference_route_http(ctx, table):
    """HTTP-level pin of the contract above: the constant test passes even if the
    reference route stopped consulting the allowlist, so exercise the behavior.
    The table check precedes the reference lookup, so reference_idx need not
    exist."""
    resp = await ctx["sa"].post(URL_REFERENCE_DOGET.format(reference_idx=1), json={"table": table})
    assert resp.status_code == 422, resp.text

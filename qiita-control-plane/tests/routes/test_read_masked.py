"""Route tests for /mask-definition and /read-masked/ticket/doget.

Covers the mask-definition mint endpoint (service-account + read_masked:doget
guarded; idempotency through HTTP), the masked-read DoGet ticket endpoint
(auth matrix, the signed ticket's mandatory (prep_sample_idx, mask_idx) filter,
and the read_masked table allowlist membership), plus the request layer's
rejection of a body without a positive pair.

These tests assert the signing, validation and rejection logic only; the DoGet
round trip against a live data plane is the integration tier's.
"""

import base64
import json
import secrets
import struct

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import (
    URL_MASK_DEFINITION_PREFIX,
    URL_READ_MASKED_DOGET,
    URL_REFERENCE_DOGET,
)
from qiita_common.auth_constants import Scope, TokenOrigin

from qiita_control_plane.auth.token import mint_api_token
from qiita_control_plane.repositories.block import MASK_SAMPLE_COMPLETED, MASK_SAMPLE_PENDING
from qiita_control_plane.repositories.mask_definition import mint_mask_definition
from qiita_control_plane.testing.db_seeds import (
    seed_bare_reference,
    seed_biosample_with_sequenced_prep_sample,
    seed_user_principal,
)
from qiita_control_plane.testing.db_teardown import delete_principal, teardown_entity_graph

pytestmark = pytest.mark.db


async def _seed_gate(pool, principal_idx, *, state):
    """Seed a real (prep_sample, mask_definition) pair, plus a mask_sample gate row
    in `state` when `state` is not None (no row otherwise). Returns
    `(prep_sample_idx, mask_idx, biosample_idx)`; caller cleans up via
    `_cleanup_gate`."""
    biosample_idx, prep_sample_idx = await seed_biosample_with_sequenced_prep_sample(
        pool, owner_idx=principal_idx
    )
    async with pool.acquire() as conn:
        mask = await mint_mask_definition(
            conn,
            filter_workflow="read-mask",
            filter_version="1.0.0",
            params={"workflow": "read-mask", "s": secrets.token_hex(4)},
            principal_idx=principal_idx,
        )
    mask_idx = mask["mask_idx"]
    if state is not None:
        await pool.execute(
            "INSERT INTO qiita.mask_sample (mask_idx, prep_sample_idx, state) VALUES ($1, $2, $3)",
            mask_idx,
            prep_sample_idx,
            state,
        )
    return prep_sample_idx, mask_idx, biosample_idx


async def _cleanup_gate(pool, prep_sample_idx, mask_idx, biosample_idx):
    await teardown_entity_graph(
        pool, study_idxs=[], biosample_idxs=[biosample_idx], prep_sample_idxs=[prep_sample_idx]
    )
    await pool.execute("DELETE FROM qiita.mask_definition WHERE mask_idx = $1", mask_idx)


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
    """Route-test context: the three AsyncClients (anon, regular user, compute
    SA) plus a seeded principal that owns the masks."""
    from qiita_control_plane.config import Settings
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    app.state.settings = Settings(
        database_url="unused",
        flight_signing_key=_TEST_SEED,
        data_plane_url="unused",
    )
    transport = ASGITransport(app=app)

    suffix = secrets.token_hex(4)
    principal_idx = await seed_user_principal(postgres_pool, prefix="rm-route", suffix=suffix)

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
        yield {
            "pool": postgres_pool,
            "anon": anon,
            "user": user,
            "sa": sa,
            "sa_session": compute_worker_service_account,
            "principal_idx": principal_idx,
        }

    # Masks minted by the compute SA principal are cleaned up here.
    await postgres_pool.execute(
        "DELETE FROM qiita.mask_definition WHERE created_by_idx = $1",
        compute_worker_service_account["principal_idx"],
    )
    await delete_principal(postgres_pool, principal_idx)


@pytest_asyncio.fixture
async def sa_no_scope_client(postgres_pool, compute_worker_service_account):
    """An SA token carrying a worker scope that is NOT read_masked:doget, so the
    require_scope 403 path is exercised."""
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=compute_worker_service_account["principal_idx"],
        label=f"sa-no-rm-{secrets.token_hex(4)}",
        scopes=[Scope.FEATURE_MINT],
        origin=TokenOrigin.SERVICE,
    )
    transport = ASGITransport(app=app)
    async with AsyncClient(
        transport=transport,
        base_url="http://test",
        headers={"Authorization": f"Bearer {plaintext}"},
    ) as client:
        yield client


_MASK_BODY = {"filter_workflow": "host_filter", "filter_version": "1.0.0", "params": {"k": "v"}}
_DOGET_BODY = {"prep_sample_idx": 7, "mask_idx": 3}


# ---------------------------------------------------------------------------
# POST /mask-definition — auth matrix
# ---------------------------------------------------------------------------


async def test_mint_anonymous_401(ctx):
    resp = await ctx["anon"].post(URL_MASK_DEFINITION_PREFIX, json=_MASK_BODY)
    assert resp.status_code == 401, resp.text


async def test_mint_human_user_403(ctx, postgres_pool, regular_user_session):
    """Humans can't mint even carrying the scope — require_service rejects the
    HumanUser before require_scope runs."""
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=regular_user_session["principal_idx"],
        label=f"human-rm-{secrets.token_hex(4)}",
        scopes=[Scope.SELF_PROFILE, Scope.READ_MASKED_DOGET],
        origin=TokenOrigin.CLI,
    )
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {plaintext}"},
    ) as human:
        resp = await human.post(URL_MASK_DEFINITION_PREFIX, json=_MASK_BODY)
    assert resp.status_code == 403, resp.text
    assert "service accounts" in resp.json()["detail"]


async def test_mint_sa_without_scope_403(ctx, sa_no_scope_client):
    resp = await sa_no_scope_client.post(URL_MASK_DEFINITION_PREFIX, json=_MASK_BODY)
    assert resp.status_code == 403, resp.text
    assert "read_masked:doget" in resp.json()["detail"]


# ---------------------------------------------------------------------------
# POST /mask-definition — happy path + idempotency
# ---------------------------------------------------------------------------


async def test_mint_sa_happy_path(ctx):
    resp = await ctx["sa"].post(URL_MASK_DEFINITION_PREFIX, json=_MASK_BODY)
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["mask_idx"] > 0
    assert body["filter_workflow"] == "host_filter"
    assert body["params"] == {"k": "v"}


async def test_mint_idempotent_same_params_same_idx(ctx):
    first = await ctx["sa"].post(URL_MASK_DEFINITION_PREFIX, json=_MASK_BODY)
    second = await ctx["sa"].post(
        URL_MASK_DEFINITION_PREFIX,
        json={"filter_workflow": "host_filter", "filter_version": "1.0.0", "params": {"k": "v"}},
    )
    assert first.status_code == 201 and second.status_code == 201
    assert first.json()["mask_idx"] == second.json()["mask_idx"]


async def test_mint_different_params_different_idx(ctx):
    a = await ctx["sa"].post(URL_MASK_DEFINITION_PREFIX, json=_MASK_BODY)
    b = await ctx["sa"].post(
        URL_MASK_DEFINITION_PREFIX,
        json={
            "filter_workflow": "host_filter",
            "filter_version": "1.0.0",
            "params": {"k": "OTHER"},
        },
    )
    assert a.json()["mask_idx"] != b.json()["mask_idx"]


async def test_mint_refuses_a_reference_named_by_another_shape_400(ctx):
    resp = await ctx["sa"].post(
        URL_MASK_DEFINITION_PREFIX,
        json={**_MASK_BODY, "params": {"resolved_syndna": {"reference_idx": "4"}}},
    )
    assert resp.status_code == 400, resp.text
    assert """resolved_syndna["reference_idx"]='4'""" in resp.json()["detail"]


async def test_mint_refuses_a_deleted_reference_409(ctx, postgres_pool):
    deleted = await seed_bare_reference(postgres_pool, label="mask-mint-deleted")
    await postgres_pool.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", deleted)
    resp = await ctx["sa"].post(
        URL_MASK_DEFINITION_PREFIX,
        json={**_MASK_BODY, "params": {"host_rype_reference_idx": deleted}},
    )
    assert resp.status_code == 409, resp.text
    assert str(deleted) in resp.json()["detail"]


async def test_mint_rejects_extra_fields_422(ctx):
    resp = await ctx["sa"].post(
        URL_MASK_DEFINITION_PREFIX,
        json={**_MASK_BODY, "smuggled": "x"},
    )
    assert resp.status_code == 422, resp.text


# ---------------------------------------------------------------------------
# POST /read-masked/ticket/doget — auth matrix
# ---------------------------------------------------------------------------


async def test_doget_anonymous_401(ctx):
    resp = await ctx["anon"].post(URL_READ_MASKED_DOGET, json=_DOGET_BODY)
    assert resp.status_code == 401, resp.text


async def test_doget_human_user_403(ctx, postgres_pool, regular_user_session):
    from qiita_control_plane.main import app

    app.state.pool = postgres_pool
    plaintext, _ = await mint_api_token(
        postgres_pool,
        principal_idx=regular_user_session["principal_idx"],
        label=f"human-doget-{secrets.token_hex(4)}",
        scopes=[Scope.SELF_PROFILE, Scope.READ_MASKED_DOGET],
        origin=TokenOrigin.CLI,
    )
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": f"Bearer {plaintext}"},
    ) as human:
        resp = await human.post(URL_READ_MASKED_DOGET, json=_DOGET_BODY)
    assert resp.status_code == 403, resp.text
    assert "service accounts" in resp.json()["detail"]


async def test_doget_sa_without_scope_403(ctx, sa_no_scope_client):
    resp = await sa_no_scope_client.post(URL_READ_MASKED_DOGET, json=_DOGET_BODY)
    assert resp.status_code == 403, resp.text
    assert "read_masked:doget" in resp.json()["detail"]


# ---------------------------------------------------------------------------
# POST /read-masked/ticket/doget — signed ticket contents (mandatory filter)
# ---------------------------------------------------------------------------


async def test_doget_signs_mandatory_filter(ctx):
    """A 'completed' gate under the mask → a signed ticket carrying BOTH
    identifiers as a non-empty filter."""
    pool = ctx["pool"]
    prep, mask, bs = await _seed_gate(pool, ctx["principal_idx"], state=MASK_SAMPLE_COMPLETED)
    try:
        resp = await ctx["sa"].post(
            URL_READ_MASKED_DOGET, json={"prep_sample_idx": prep, "mask_idx": mask}
        )
        assert resp.status_code == 201, resp.text
        payload = _decode_ticket_payload(resp.json()["ticket"])
        # read_masked table + BOTH identifiers present and non-empty.
        assert payload["table"] == "read_masked"
        assert payload["filter"] == {"prep_sample_idx": [prep], "mask_idx": [mask]}
        # No projection asked for, none signed: the data plane streams the full shape.
        assert "columns" not in payload
    finally:
        await _cleanup_gate(pool, prep, mask, bs)


async def test_doget_signs_a_requested_projection(ctx):
    """A `columns` list rides the ticket in the caller's order."""
    pool = ctx["pool"]
    prep, mask, bs = await _seed_gate(pool, ctx["principal_idx"], state=MASK_SAMPLE_COMPLETED)
    try:
        resp = await ctx["sa"].post(
            URL_READ_MASKED_DOGET,
            json={
                "prep_sample_idx": prep,
                "mask_idx": mask,
                "columns": ["read_id", "sequence_idx"],
            },
        )
        assert resp.status_code == 201, resp.text
        payload = _decode_ticket_payload(resp.json()["ticket"])
        assert payload["columns"] == ["read_id", "sequence_idx"]
        assert payload["filter"] == {"prep_sample_idx": [prep], "mask_idx": [mask]}
    finally:
        await _cleanup_gate(pool, prep, mask, bs)


@pytest.mark.parametrize(
    "columns",
    [
        pytest.param(["sequence_idx", "left_trim1"], id="unknown"),
        pytest.param(["read_id", "read_id"], id="duplicate"),
        pytest.param(["read_id; DROP TABLE read"], id="injection-shaped"),
        pytest.param([], id="empty"),
    ],
)
async def test_doget_bad_column_list_422(ctx, columns):
    """A bad projection is refused at mint and never signed. The empty case is
    the one that only this layer can catch: on the wire an empty list is
    indistinguishable from an absent one, which means the full shape."""
    pool = ctx["pool"]
    prep, mask, bs = await _seed_gate(pool, ctx["principal_idx"], state=MASK_SAMPLE_COMPLETED)
    try:
        resp = await ctx["sa"].post(
            URL_READ_MASKED_DOGET,
            json={"prep_sample_idx": prep, "mask_idx": mask, "columns": columns},
        )
        assert resp.status_code == 422, resp.text
    finally:
        await _cleanup_gate(pool, prep, mask, bs)


@pytest.mark.parametrize("state", [None, MASK_SAMPLE_PENDING])
async def test_doget_refuses_when_not_masked_complete(ctx, state):
    """The completion gate: a 'pending' gate (a covering block still in flight) or
    NO gate row (absence is not exempt) both 409 — an in-flight/absent pass-set
    would silently truncate. This is the third read_masked-ticket door; it must be
    gated exactly like the human export ticket route, so the invariant is uniform:
    every path that mints a read_masked ticket requires 'completed'."""
    pool = ctx["pool"]
    prep, mask, bs = await _seed_gate(pool, ctx["principal_idx"], state=state)
    try:
        resp = await ctx["sa"].post(
            URL_READ_MASKED_DOGET, json={"prep_sample_idx": prep, "mask_idx": mask}
        )
        assert resp.status_code == 409, resp.text
        detail = resp.json()["detail"]
        assert detail["mask_state"] == state
        assert detail["prep_sample_idx"] == prep and detail["mask_idx"] == mask
    finally:
        await _cleanup_gate(pool, prep, mask, bs)


async def test_doget_table_is_in_cp_allowlist(ctx):
    """The table the route signs must be in the CP-side DoGet allowlist that
    mirrors the data plane's ALLOWED_TABLES."""
    from qiita_control_plane.routes.reference import _DOGET_ALLOWED_TABLES

    assert "read_masked" in _DOGET_ALLOWED_TABLES


def test_cp_doget_allowlist_matches_the_rust_one_exactly():
    """`_DOGET_ALLOWED_TABLES` is a hand-copy of the data plane's `ALLOWED_TABLES`
    (flight_service/query.rs). The CP signs tickets; the DP serves them. The two lists must
    be IDENTICAL, and the failure when they aren't is asymmetric and silent:

    * a table in the DP list but not the CP one is UNREACHABLE — the DP would serve
      it happily, but nobody can sign a ticket for it, so the feature simply does not
      work and no test notices (this is exactly what happened when
      `reference_annotation` was added to the DP list alone);
    * a table in the CP list but not the DP one mints tickets the DP then rejects.

    The comment above `_DOGET_ALLOWED_TABLES` has always said "must stay in sync with
    it" — this is what makes that true. Rust cannot import the Python set and vice
    versa, so the const is parsed out of the source, exactly as
    `test_read_mask_counts` does for the mask-reason lists.
    """
    import re
    from pathlib import Path

    from qiita_control_plane.routes.reference import _DOGET_ALLOWED_TABLES

    src = (
        Path(__file__).resolve().parents[3]
        / "qiita-data-plane"
        / "src"
        / "flight_service"
        / "query.rs"
    ).read_text()
    m = re.search(r"const ALLOWED_TABLES: &\[&str\] = &\[(.*?)\];", src, flags=re.DOTALL)
    assert m, "ALLOWED_TABLES not found in flight_service/query.rs"
    rust_tables = set(re.findall(r'"([^"]+)"', m.group(1)))

    assert rust_tables == set(_DOGET_ALLOWED_TABLES), (
        "the CP DoGet allowlist and the data plane's ALLOWED_TABLES have drifted; "
        f"only in Rust: {sorted(rust_tables - set(_DOGET_ALLOWED_TABLES))}; "
        f"only in Python: {sorted(set(_DOGET_ALLOWED_TABLES) - rust_tables)}"
    )


async def test_doget_read_masked_not_signable_via_reference_route(ctx):
    """The reference DoGet route must NOT accept read_masked — that surface is
    served only by this route, with its mandatory (prep_sample_idx, mask_idx)
    filter, never with a reference_idx filter."""
    from qiita_control_plane.routes.reference import _REFERENCE_DOGET_TABLES

    assert "read_masked" not in _REFERENCE_DOGET_TABLES


async def test_doget_read_masked_rejected_by_reference_route_http(ctx):
    """HTTP-level pin of the contract above: POSTing table='read_masked' to the
    reference DoGet route is rejected (422) before any reference lookup. The
    constant test passes even if the route stopped consulting the allowlist;
    this exercises the actual behavior. ctx['sa'] holds tickets:doget, and the
    table check precedes the reference-active DB check, so reference_idx need
    not exist."""
    resp = await ctx["sa"].post(
        URL_REFERENCE_DOGET.format(reference_idx=1),
        json={"table": "read_masked"},
    )
    assert resp.status_code == 422, resp.text


@pytest.mark.parametrize(
    "bad_body",
    [
        {"prep_sample_idx": 0, "mask_idx": 4},  # gt=0 violated
        {"prep_sample_idx": 11, "mask_idx": 0},
        {"prep_sample_idx": -1, "mask_idx": 4},
        {"prep_sample_idx": 11},  # missing mask_idx
        {"mask_idx": 4},  # missing prep_sample_idx
        {"prep_sample_idx": 11, "mask_idx": 4, "smuggled": "x"},  # extra field
    ],
)
async def test_doget_rejects_empty_or_partial_filter_422(ctx, bad_body):
    """A request that would produce an empty or partial filter is rejected at the
    request layer (422), before the signer's own check of a positive
    (prep_sample_idx, mask_idx) pair (`auth.tickets.sign_read_masked`), so an
    unfiltered read_masked ticket is never signed."""
    resp = await ctx["sa"].post(URL_READ_MASKED_DOGET, json=bad_body)
    assert resp.status_code == 422, resp.text

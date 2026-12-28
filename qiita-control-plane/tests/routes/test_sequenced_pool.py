"""Integration tests for POST /api/v1/sequencing-run/{idx}/sequenced-pool.

Exercises happy paths under wet_lab_admin and system_admin, the scope
guard, the caller-creator guard on the path's sequencing_run
(`require_caller_owns_run`, wet_lab_admin+ bypass), Pydantic body
validation, the 404 on a missing parent sequencing_run, round-trip
byte-equality of the run_preflight_blob via base64, and the
both-or-neither nullability of the (blob, filename) preflight pair.
"""

import base64
import json

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from qiita_common.api_paths import URL_SEQUENCING_RUN_SEQUENCED_POOL
from qiita_common.models import LEGACY_IDX_RESERVED_CEILING, RUN_PREFLIGHT_MAX_BYTES

from qiita_control_plane.main import app
from qiita_control_plane.repositories._sample_helpers import TransientWriteRaceError
from qiita_control_plane.routes import sequencing_run as sequencing_run_routes
from qiita_control_plane.testing.db_seeds import free_reserved_pool_idx
from qiita_control_plane.testing.db_teardown import delete_idxs

from .conftest import unique_instrument_id

pytestmark = pytest.mark.db


# ---------------------------------------------------------------------------
# FK-reverse cleanup
# ---------------------------------------------------------------------------


async def _cleanup_tracked(pool, created: dict) -> None:
    """Drop tracked rows in FK-reverse order: sequenced_pool then
    sequencing_run."""
    await delete_idxs(pool, "sequenced_pool", created["sequenced_pool"])
    await delete_idxs(pool, "sequencing_run", created["sequencing_run"])


@pytest_asyncio.fixture
async def ctx(role_keyed_clients):
    """Per-test fixture: route-keyed AsyncClient triple plus a `created`
    tracker for FK-reverse teardown."""
    created: dict = {"sequencing_run": [], "sequenced_pool": []}
    yield {**role_keyed_clients, "created": created}
    await _cleanup_tracked(role_keyed_clients["pool"], created)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def _seed_sequencing_run(ctx, suffix: str) -> int:
    """Insert a minimal sequencing_run row owned by the wet_lab_admin
    session, track for cleanup, and return its idx."""
    idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.sequencing_run (instrument_run_id, platform, created_by_idx)"
        " VALUES ($1, 'illumina'::qiita.platform, $2) RETURNING idx",
        unique_instrument_id(suffix),
        ctx["wet_session"]["principal_idx"],
    )
    ctx["created"]["sequencing_run"].append(idx)
    return idx


def _b64(blob: bytes) -> str:
    """Encode a bytes value for a JSON body field of type bytes (Pydantic
    decodes base64 automatically on the receiving side)."""
    return base64.b64encode(blob).decode("ascii")


async def _post_pool(client, ctx, sequencing_run_idx: int, **body):
    """POST the route and, on 201, track the created sequenced_pool idx."""
    resp = await client.post(
        URL_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=sequencing_run_idx),
        json=body,
    )
    if resp.status_code == 201:
        ctx["created"]["sequenced_pool"].append(resp.json()["sequenced_pool_idx"])
    return resp


# ===========================================================================
# Happy paths
# ===========================================================================


async def test_create_sequenced_pool_wet_lab_admin_minimal(ctx):
    # Minimal happy path: required blob + filename only. Verifies the
    # blob round-trips bytes-identical via base64 + BYTEA.
    run_idx = await _seed_sequencing_run(ctx, "wet")
    blob = b"\x00\x01\x02SQLite-magic-bytes-and-more\xff\xfe"
    resp = await _post_pool(
        ctx["wet"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(blob),
        run_preflight_filename="run-preflight.sqlite",
    )
    assert resp.status_code == 201, resp.text
    rj = resp.json()
    expected = {
        # Auto-generated; copy actual into expected so the equality
        # confirms field presence without pinning the idx value.
        "sequenced_pool_idx": rj["sequenced_pool_idx"],
    }
    assert rj == expected

    # Round-trip check: BYTEA stored byte-identical, filename matches,
    # FK back to the parent run is intact.
    row = await ctx["pool"].fetchrow(
        "SELECT sequencing_run_idx, run_preflight_blob, run_preflight_filename,"
        " extra_metadata, created_by_idx"
        " FROM qiita.sequenced_pool WHERE idx = $1",
        rj["sequenced_pool_idx"],
    )
    # asyncpg returns BYTEA as a memoryview; coerce to bytes for equality.
    actual = dict(row)
    actual["run_preflight_blob"] = bytes(actual["run_preflight_blob"])
    expected = {
        "sequencing_run_idx": run_idx,
        "run_preflight_blob": blob,
        "run_preflight_filename": "run-preflight.sqlite",
        "extra_metadata": None,
        "created_by_idx": ctx["wet_session"]["principal_idx"],
    }
    assert actual == expected


async def test_create_sequenced_pool_system_admin_with_extra_metadata(ctx):
    # System_admin posts with extra_metadata; verifies the JSONB column
    # round-trips the supplied dict.
    run_idx = await _seed_sequencing_run(ctx, "adm")
    resp = await _post_pool(
        ctx["admin"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(b"ABC"),
        run_preflight_filename="lane1.sqlite",
        extra_metadata={"lane": 1, "tag": "ADM"},
    )
    assert resp.status_code == 201, resp.text
    row = await ctx["pool"].fetchrow(
        "SELECT extra_metadata FROM qiita.sequenced_pool WHERE idx = $1",
        resp.json()["sequenced_pool_idx"],
    )
    assert json.loads(row["extra_metadata"]) == {"lane": 1, "tag": "ADM"}


# ===========================================================================
# Auth / scope / role guards
# ===========================================================================


async def test_create_sequenced_pool_anonymous_401(ctx):
    # No Authorization header → require_complete_profile chain raises 401.
    app.state.pool = ctx["pool"]
    run_idx = await _seed_sequencing_run(ctx, "anon")
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as anon:
        resp = await anon.post(
            URL_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=run_idx),
            json={
                "run_preflight_blob": _b64(b"X"),
                "run_preflight_filename": "f.sqlite",
            },
        )
    assert resp.status_code == 401


async def test_create_sequenced_pool_missing_scope_403(ctx, no_prep_sample_write_client):
    # PAT omits Scope.PREP_SAMPLE_WRITE → require_scope rejects with 403.
    run_idx = await _seed_sequencing_run(ctx, "noscope")
    resp = await no_prep_sample_write_client.post(
        URL_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=run_idx),
        json={
            "run_preflight_blob": _b64(b"X"),
            "run_preflight_filename": "f.sqlite",
        },
    )
    assert resp.status_code == 403
    assert "prep_sample:write" in resp.json()["detail"]


async def test_create_sequenced_pool_regular_user_not_creator_403(ctx):
    # Regular user attempts to attach a pool to a run created by the
    # wet_lab_admin (see `_seed_sequencing_run`). require_scope passes
    # (prep_sample:write is in the USER ceiling) but
    # require_caller_owns_run() rejects with 403 because the caller is
    # not the run's `created_by_idx`. The 403 detail names the run so a
    # client can see *why* it was denied.
    run_idx = await _seed_sequencing_run(ctx, "user")
    resp = await _post_pool(
        ctx["user"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(b"X"),
        run_preflight_filename="f.sqlite",
    )
    assert resp.status_code == 403
    assert f"sequencing_run {run_idx}" in resp.json()["detail"]


async def test_create_sequenced_pool_regular_user_creator_passes(ctx):
    # Regular user creates their own run, then posts a pool against it;
    # require_caller_owns_run sees them as the creator and the create
    # succeeds. Pins the end-to-end user-CLI flow.
    run_idx = await ctx["pool"].fetchval(
        "INSERT INTO qiita.sequencing_run (instrument_run_id, platform, created_by_idx)"
        " VALUES ($1, 'illumina'::qiita.platform, $2) RETURNING idx",
        unique_instrument_id("user-creator"),
        ctx["user_session"]["principal_idx"],
    )
    ctx["created"]["sequencing_run"].append(run_idx)

    resp = await _post_pool(
        ctx["user"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(b"\x00\x01"),
        run_preflight_filename="user.sqlite",
    )
    assert resp.status_code == 201, resp.text


# ===========================================================================
# Path / data validation
# ===========================================================================


async def test_create_sequenced_pool_nonexistent_run_404(ctx):
    # The pre-flight existence check fires before the write transaction;
    # a run idx past the highest existing row returns 404.
    max_idx = await ctx["pool"].fetchval("SELECT COALESCE(MAX(idx), 0) FROM qiita.sequencing_run")
    resp = await ctx["wet"].post(
        URL_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=max_idx + 100_000),
        json={
            "run_preflight_blob": _b64(b"X"),
            "run_preflight_filename": "f.sqlite",
        },
    )
    assert resp.status_code == 404
    assert "not found" in resp.json()["detail"]


async def test_create_sequenced_pool_empty_blob_422(ctx):
    # The Pydantic min_length=1 on `bytes` rejects an empty blob; the
    # zero-byte base64 encoding "" trips the validator without reaching SQL.
    run_idx = await _seed_sequencing_run(ctx, "empty")
    resp = await ctx["wet"].post(
        URL_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=run_idx),
        json={
            "run_preflight_blob": "",
            "run_preflight_filename": "f.sqlite",
        },
    )
    assert resp.status_code == 422


async def test_create_sequenced_pool_blob_without_filename_422(ctx):
    # The run preflight is a co-populated pair: a blob with no filename
    # trips the both-or-neither model_validator (422) before reaching SQL.
    run_idx = await _seed_sequencing_run(ctx, "nofile")
    resp = await ctx["wet"].post(
        URL_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=run_idx),
        json={"run_preflight_blob": _b64(b"X")},
    )
    assert resp.status_code == 422


async def test_create_sequenced_pool_filename_without_blob_422(ctx):
    # Symmetric to the blob-only case: a filename with no blob trips the
    # both-or-neither model_validator (422).
    run_idx = await _seed_sequencing_run(ctx, "noblob")
    resp = await ctx["wet"].post(
        URL_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=run_idx),
        json={"run_preflight_filename": "f.sqlite"},
    )
    assert resp.status_code == 422


async def test_create_sequenced_pool_empty_filename_422(ctx):
    # min_length=1 rejects an empty filename even when a blob is present;
    # the validator trips without reaching SQL.
    run_idx = await _seed_sequencing_run(ctx, "emptyfn")
    resp = await ctx["wet"].post(
        URL_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=run_idx),
        json={
            "run_preflight_blob": _b64(b"X"),
            "run_preflight_filename": "",
        },
    )
    assert resp.status_code == 422


async def test_create_sequenced_pool_no_preflight_201(ctx):
    # Neither blob nor filename: a pool with no preflight is valid. Both
    # columns land NULL; the row round-trips by full-object equality.
    run_idx = await _seed_sequencing_run(ctx, "noprefl")
    resp = await _post_pool(
        ctx["wet"],
        ctx,
        run_idx,
        extra_metadata={"lane": 2},
    )
    assert resp.status_code == 201, resp.text
    row = await ctx["pool"].fetchrow(
        "SELECT sequencing_run_idx, run_preflight_blob, run_preflight_filename,"
        " extra_metadata, created_by_idx"
        " FROM qiita.sequenced_pool WHERE idx = $1",
        resp.json()["sequenced_pool_idx"],
    )
    actual = dict(row)
    actual["extra_metadata"] = json.loads(actual["extra_metadata"])
    expected = {
        "sequencing_run_idx": run_idx,
        "run_preflight_blob": None,
        "run_preflight_filename": None,
        "extra_metadata": {"lane": 2},
        "created_by_idx": ctx["wet_session"]["principal_idx"],
    }
    assert actual == expected


async def test_create_sequenced_pool_preflight_at_limit_201_one_byte_over_422(ctx):
    """Tests the case where the preflight is RUN_PREFLIGHT_MAX_BYTES, then one
    byte more: the first is stored whole, the second refused naming the field,
    with no pool created."""
    run_idx = await _seed_sequencing_run(ctx, "preflcap")
    at_cap = b"\x01" * RUN_PREFLIGHT_MAX_BYTES
    ok = await _post_pool(
        ctx["wet"], ctx, run_idx, run_preflight_blob=_b64(at_cap), run_preflight_filename="a.db"
    )
    assert ok.status_code == 201, ok.text[:200]
    stored = await ctx["pool"].fetchval(
        "SELECT octet_length(run_preflight_blob) FROM qiita.sequenced_pool WHERE idx = $1",
        ok.json()["sequenced_pool_idx"],
    )

    over = await _post_pool(
        ctx["wet"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(at_cap + b"\x01"),
        run_preflight_filename="b.db",
    )
    pools = await ctx["pool"].fetchval(
        "SELECT count(*) FROM qiita.sequenced_pool WHERE sequencing_run_idx = $1", run_idx
    )
    refused = [(e["loc"], e["type"]) for e in over.json()["detail"]]
    actual = (stored, over.status_code, refused, pools)
    expected = (RUN_PREFLIGHT_MAX_BYTES, 422, [(["body", "run_preflight_blob"], "too_long")], 1)
    assert actual == expected


async def test_create_sequenced_pool_extra_field_422(ctx):
    # The request model carries extra="forbid"; an unknown field fails the
    # Pydantic validation rather than being silently dropped.
    run_idx = await _seed_sequencing_run(ctx, "xtra")
    resp = await ctx["wet"].post(
        URL_SEQUENCING_RUN_SEQUENCED_POOL.format(sequencing_run_idx=run_idx),
        json={
            "run_preflight_blob": _b64(b"X"),
            "run_preflight_filename": "f.sqlite",
            "lane": 1,
        },
    )
    assert resp.status_code == 422


# ===========================================================================
# Find-or-create idempotency (content-keyed on run_preflight_sha256)
# ===========================================================================


async def test_create_sequenced_pool_find_or_create_same_content_returns_200(ctx):
    # Same content (same filename too) → 200 with the existing idx. Required so
    # the bundled qiita submit-bcl-convert CLI's three POSTs converge on retry
    # without operator cleanup.
    run_idx = await _seed_sequencing_run(ctx, "foc-same")
    blob = b"SQLite header\x00\x01\x02\xff"
    r1 = await _post_pool(
        ctx["wet"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(blob),
        run_preflight_filename="preflight.db",
    )
    assert r1.status_code == 201, r1.text
    first_idx = r1.json()["sequenced_pool_idx"]

    r2 = await _post_pool(
        ctx["wet"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(blob),
        run_preflight_filename="preflight.db",
    )
    assert r2.status_code == 200, r2.text
    assert r2.json()["sequenced_pool_idx"] == first_idx


async def test_create_sequenced_pool_same_content_different_filename_returns_200(ctx):
    # THE fix (issue #206 defect 1): byte-identical preflight re-uploaded under a
    # DIFFERENT filename must resolve to the SAME pool — find-or-create keys on
    # content (run_preflight_sha256), not filename. Previously this minted a
    # duplicate pool (the run-15 bug).
    run_idx = await _seed_sequencing_run(ctx, "foc-rename")
    blob = b"identical-preflight-bytes\x00\x99"
    r1 = await _post_pool(
        ctx["wet"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(blob),
        run_preflight_filename="15902_18556_preflight.sqlite",
    )
    assert r1.status_code == 201, r1.text
    first_idx = r1.json()["sequenced_pool_idx"]

    r2 = await _post_pool(
        ctx["wet"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(blob),
        run_preflight_filename="15928_18558_preflight.sqlite",
    )
    assert r2.status_code == 200, r2.text
    assert r2.json()["sequenced_pool_idx"] == first_idx


async def test_create_sequenced_pool_different_content_creates_new(ctx):
    # Genuinely different preflight content (different filename too) → a new,
    # distinct pool. The content key does not over-collapse distinct uploads.
    run_idx = await _seed_sequencing_run(ctx, "foc-distinct")
    r1 = await _post_pool(
        ctx["wet"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(b"library-A-bytes"),
        run_preflight_filename="poolA.sqlite",
    )
    assert r1.status_code == 201, r1.text
    r2 = await _post_pool(
        ctx["wet"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(b"library-B-bytes-differ"),
        run_preflight_filename="poolB.sqlite",
    )
    assert r2.status_code == 201, r2.text
    assert r1.json()["sequenced_pool_idx"] != r2.json()["sequenced_pool_idx"]


async def test_create_sequenced_pool_same_content_metadata_mismatch_returns_409(ctx):
    # Same content but disagreeing extra_metadata → 409 PayloadMismatch on the
    # extra_metadata field (the content matched, the JSON sidecar did not).
    run_idx = await _seed_sequencing_run(ctx, "foc-meta")
    blob = b"same-content-bytes"
    r1 = await _post_pool(
        ctx["wet"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(blob),
        run_preflight_filename="preflight.db",
        extra_metadata={"lane": 1},
    )
    assert r1.status_code == 201, r1.text

    r2 = await _post_pool(
        ctx["wet"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(blob),
        run_preflight_filename="preflight.db",
        extra_metadata={"lane": 2},
    )
    assert r2.status_code == 409, r2.text
    assert r2.json()["detail"]["conflicting_field"] == "extra_metadata"


async def test_create_sequenced_pool_different_content_same_filename_returns_409(ctx):
    # By design: a DIFFERENT-content upload that reuses an existing filename in
    # the run trips the (permanent) filename index and is surfaced as a 409
    # (PayloadMismatch on the filename), never a raw 500. Distinct pools must
    # differ in both content and filename. The detail names both remedies, since
    # a separate pool (rename) and the same pool with changed bytes (resubmit the
    # original) look identical from here.
    run_idx = await _seed_sequencing_run(ctx, "foc-fname")
    r1 = await _post_pool(
        ctx["wet"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(b"AAAA"),
        run_preflight_filename="preflight.db",
    )
    assert r1.status_code == 201, r1.text

    r2 = await _post_pool(
        ctx["wet"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(b"BBBBBBBB"),
        run_preflight_filename="preflight.db",
    )
    assert r2.status_code == 409, r2.text
    detail = r2.json()["detail"]
    assert detail["conflicting_field"] == "run_preflight_filename"
    assert "exactly as it was first submitted" in detail["existing_value"]
    assert "give this pre-flight file a different name" in detail["existing_value"]


async def test_create_sequenced_pool_no_preflight_always_creates_201(ctx):
    # Both the content index (sequenced_pool_one_per_run_and_hash) and the
    # legacy filename index are partial WHERE the key IS NOT NULL, and
    # sha256(NULL) IS NULL, so a no-preflight pool sits outside both and every
    # call creates a fresh row. Locks in the carve-out the bundled CLI relies
    # on for retry semantics on pools with no preflight to attach.
    run_idx = await _seed_sequencing_run(ctx, "foc-nopre")
    r1 = await _post_pool(ctx["wet"], ctx, run_idx)
    assert r1.status_code == 201, r1.text
    r2 = await _post_pool(ctx["wet"], ctx, run_idx)
    assert r2.status_code == 201, r2.text
    assert r1.json()["sequenced_pool_idx"] != r2.json()["sequenced_pool_idx"]


# ===========================================================================
# Explicit sequenced_pool_idx — the band reserved for legacy Qiita preps
# ===========================================================================


async def test_create_sequenced_pool_system_admin_explicit_idx_lands_there(ctx):
    """A system_admin's explicit sequenced_pool_idx is the row's idx."""
    run_idx = await _seed_sequencing_run(ctx, "idx-admin")
    pool_idx = await free_reserved_pool_idx(ctx["pool"])
    resp = await _post_pool(
        ctx["admin"],
        ctx,
        run_idx,
        sequenced_pool_idx=pool_idx,
        run_preflight_blob=_b64(b"explicit-idx-preflight"),
        run_preflight_filename="preflight.db",
    )
    assert resp.status_code == 201, resp.text
    assert resp.json()["sequenced_pool_idx"] == pool_idx
    row = await ctx["pool"].fetchrow(
        "SELECT sequencing_run_idx, run_preflight_filename FROM qiita.sequenced_pool"
        " WHERE idx = $1",
        pool_idx,
    )
    assert dict(row) == {"sequencing_run_idx": run_idx, "run_preflight_filename": "preflight.db"}


async def test_create_sequenced_pool_explicit_idx_below_system_admin_403(ctx):
    """An explicit sequenced_pool_idx is system_admin only; wet_lab_admin, which
    passes the run-creator guard, still may not choose the idx."""
    run_idx = await _seed_sequencing_run(ctx, "idx-wet")
    pool_idx = await free_reserved_pool_idx(ctx["pool"])
    resp = await _post_pool(
        ctx["wet"],
        ctx,
        run_idx,
        sequenced_pool_idx=pool_idx,
        run_preflight_blob=_b64(b"wet-preflight"),
        run_preflight_filename="wet.db",
    )
    assert resp.status_code == 403, resp.text
    assert "requires system_admin" in resp.json()["detail"]
    assert (
        await ctx["pool"].fetchval("SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
        is None
    )


async def test_create_sequenced_pool_explicit_idx_in_use_409(ctx):
    """A second pool at the same explicit idx trips sequenced_pool_pkey: 409."""
    run_idx = await _seed_sequencing_run(ctx, "idx-dup")
    pool_idx = await free_reserved_pool_idx(ctx["pool"])
    first = await _post_pool(
        ctx["admin"],
        ctx,
        run_idx,
        sequenced_pool_idx=pool_idx,
        run_preflight_blob=_b64(b"first"),
        run_preflight_filename="first.db",
    )
    assert first.status_code == 201, first.text
    resp = await _post_pool(
        ctx["admin"],
        ctx,
        run_idx,
        sequenced_pool_idx=pool_idx,
        run_preflight_blob=_b64(b"second"),
        run_preflight_filename="second.db",
    )
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"] == "sequenced_pool_idx already in use"


async def test_create_sequenced_pool_explicit_idx_same_content_reuses_200(ctx):
    """Resubmitting the same preflight at the same explicit idx reuses the pool."""
    run_idx = await _seed_sequencing_run(ctx, "idx-reuse")
    pool_idx = await free_reserved_pool_idx(ctx["pool"])
    body = {
        "sequenced_pool_idx": pool_idx,
        "run_preflight_blob": _b64(b"same-content"),
        "run_preflight_filename": "preflight.db",
    }
    first = await _post_pool(ctx["admin"], ctx, run_idx, **body)
    assert first.status_code == 201, first.text
    again = await _post_pool(ctx["admin"], ctx, run_idx, **body)
    assert again.status_code == 200, again.text
    assert again.json()["sequenced_pool_idx"] == pool_idx


async def test_create_sequenced_pool_same_content_at_other_idx_409(ctx):
    """The same preflight already pooled at one idx is not answered for another:
    409 naming sequenced_pool_idx, with the existing and the asked-for idx."""
    run_idx = await _seed_sequencing_run(ctx, "idx-moved")
    first = await _post_pool(
        ctx["admin"],
        ctx,
        run_idx,
        run_preflight_blob=_b64(b"pooled-once"),
        run_preflight_filename="preflight.db",
    )
    assert first.status_code == 201, first.text
    other_idx = await free_reserved_pool_idx(ctx["pool"])
    resp = await _post_pool(
        ctx["admin"],
        ctx,
        run_idx,
        sequenced_pool_idx=other_idx,
        run_preflight_blob=_b64(b"pooled-once"),
        run_preflight_filename="preflight.db",
    )
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"] == {
        "conflicting_field": "sequenced_pool_idx",
        "existing_value": first.json()["sequenced_pool_idx"],
        "supplied_value": other_idx,
    }


@pytest.mark.parametrize("sequenced_pool_idx", [0, LEGACY_IDX_RESERVED_CEILING])
async def test_create_sequenced_pool_explicit_idx_outside_band_422(ctx, sequenced_pool_idx):
    """0 and the ceiling are outside the band (the ceiling is the identity's first
    value)."""
    run_idx = await _seed_sequencing_run(ctx, f"idx-outside-{sequenced_pool_idx}")
    resp = await _post_pool(
        ctx["admin"],
        ctx,
        run_idx,
        sequenced_pool_idx=sequenced_pool_idx,
        run_preflight_blob=_b64(b"outside-band"),
        run_preflight_filename="outside.db",
    )
    assert resp.status_code == 422, resp.text


@pytest.mark.parametrize("sequenced_pool_idx", [True, 12.0, "12"])
async def test_create_sequenced_pool_explicit_idx_must_be_a_json_integer_422(
    ctx, sequenced_pool_idx
):
    """A bool, float or numeric string is not taken as an idx."""
    run_idx = await _seed_sequencing_run(ctx, "idx-strict")
    resp = await _post_pool(
        ctx["admin"],
        ctx,
        run_idx,
        sequenced_pool_idx=sequenced_pool_idx,
        run_preflight_blob=_b64(b"strict"),
        run_preflight_filename="strict.db",
    )
    assert resp.status_code == 422, resp.text


async def test_create_sequenced_pool_explicit_idx_without_preflight_lands_and_reuses(ctx):
    """With no pre-flight the explicit idx is the key: the first POST creates the pool
    there (201, extra_metadata stored), the same body again reuses it (200)."""
    run_idx = await _seed_sequencing_run(ctx, "idx-no-preflight")
    pool_idx = await free_reserved_pool_idx(ctx["pool"])
    body = {"sequenced_pool_idx": pool_idx, "extra_metadata": {"classic_prep_id": pool_idx}}
    first = await _post_pool(ctx["admin"], ctx, run_idx, **body)
    assert first.status_code == 201, first.text
    assert first.json()["sequenced_pool_idx"] == pool_idx
    again = await _post_pool(ctx["admin"], ctx, run_idx, **body)
    assert again.status_code == 200, again.text
    assert again.json()["sequenced_pool_idx"] == pool_idx
    row = await ctx["pool"].fetchrow(
        "SELECT sequencing_run_idx, run_preflight_blob, extra_metadata"
        " FROM qiita.sequenced_pool WHERE idx = $1",
        pool_idx,
    )
    assert row["sequencing_run_idx"] == run_idx
    assert row["run_preflight_blob"] is None
    assert json.loads(row["extra_metadata"]) == {"classic_prep_id": pool_idx}


async def test_create_sequenced_pool_explicit_idx_without_preflight_resend_without_metadata_200(
    ctx,
):
    """A resend that leaves extra_metadata out is not compared: it reuses the pool and
    the stored extra_metadata stays."""
    run_idx = await _seed_sequencing_run(ctx, "idx-no-preflight-no-meta")
    pool_idx = await free_reserved_pool_idx(ctx["pool"])
    first = await _post_pool(
        ctx["admin"], ctx, run_idx, sequenced_pool_idx=pool_idx, extra_metadata={"a": 1}
    )
    assert first.status_code == 201, first.text
    again = await _post_pool(ctx["admin"], ctx, run_idx, sequenced_pool_idx=pool_idx)
    assert again.status_code == 200, again.text
    stored = await ctx["pool"].fetchval(
        "SELECT extra_metadata FROM qiita.sequenced_pool WHERE idx = $1", pool_idx
    )
    assert json.loads(stored) == {"a": 1}


async def test_create_sequenced_pool_explicit_idx_with_preflight_over_preflightless_pool_409(ctx):
    """A pre-flight POST at an idx that holds a preflight-less pool: the idx is in use,
    409."""
    run_idx = await _seed_sequencing_run(ctx, "idx-preflight-vs-none")
    pool_idx = await free_reserved_pool_idx(ctx["pool"])
    first = await _post_pool(ctx["admin"], ctx, run_idx, sequenced_pool_idx=pool_idx)
    assert first.status_code == 201, first.text
    resp = await _post_pool(
        ctx["admin"],
        ctx,
        run_idx,
        sequenced_pool_idx=pool_idx,
        run_preflight_blob=_b64(b"late-preflight"),
        run_preflight_filename="late.db",
    )
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"] == "sequenced_pool_idx already in use"


async def test_create_sequenced_pool_explicit_idx_without_preflight_on_other_run_409(ctx):
    """The idx already holds a pool on another run: a different pool, 409 naming
    sequencing_run_idx; nothing moves."""
    run_a = await _seed_sequencing_run(ctx, "idx-no-preflight-a")
    run_b = await _seed_sequencing_run(ctx, "idx-no-preflight-b")
    pool_idx = await free_reserved_pool_idx(ctx["pool"])
    first = await _post_pool(ctx["admin"], ctx, run_a, sequenced_pool_idx=pool_idx)
    assert first.status_code == 201, first.text
    resp = await _post_pool(ctx["admin"], ctx, run_b, sequenced_pool_idx=pool_idx)
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"] == {
        "conflicting_field": "sequencing_run_idx",
        "existing_value": run_a,
        "supplied_value": run_b,
    }


async def test_create_sequenced_pool_explicit_idx_without_preflight_over_preflight_pool_409(ctx):
    """The idx holds a pool with a pre-flight: a preflight-less POST at that idx is
    not that pool, 409 naming run_preflight_blob."""
    run_idx = await _seed_sequencing_run(ctx, "idx-no-preflight-vs-preflight")
    pool_idx = await free_reserved_pool_idx(ctx["pool"])
    first = await _post_pool(
        ctx["admin"],
        ctx,
        run_idx,
        sequenced_pool_idx=pool_idx,
        run_preflight_blob=_b64(b"has-preflight"),
        run_preflight_filename="preflight.db",
    )
    assert first.status_code == 201, first.text
    resp = await _post_pool(ctx["admin"], ctx, run_idx, sequenced_pool_idx=pool_idx)
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"]["conflicting_field"] == "run_preflight_blob"


async def test_create_sequenced_pool_explicit_idx_without_preflight_metadata_mismatch_409(ctx):
    """Same run and idx, no pre-flight, but different extra_metadata: 409 naming
    extra_metadata."""
    run_idx = await _seed_sequencing_run(ctx, "idx-no-preflight-meta")
    pool_idx = await free_reserved_pool_idx(ctx["pool"])
    first = await _post_pool(
        ctx["admin"], ctx, run_idx, sequenced_pool_idx=pool_idx, extra_metadata={"a": 1}
    )
    assert first.status_code == 201, first.text
    resp = await _post_pool(
        ctx["admin"], ctx, run_idx, sequenced_pool_idx=pool_idx, extra_metadata={"a": 2}
    )
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"]["conflicting_field"] == "extra_metadata"


async def test_create_sequenced_pool_explicit_idx_without_preflight_below_system_admin_403(ctx):
    """The system_admin gate holds without a pre-flight too."""
    run_idx = await _seed_sequencing_run(ctx, "idx-no-preflight-wet")
    pool_idx = await free_reserved_pool_idx(ctx["pool"])
    resp = await _post_pool(ctx["wet"], ctx, run_idx, sequenced_pool_idx=pool_idx)
    assert resp.status_code == 403, resp.text
    assert (
        await ctx["pool"].fetchval("SELECT 1 FROM qiita.sequenced_pool WHERE idx = $1", pool_idx)
        is None
    )


async def test_create_sequenced_pool_collided_row_deleted_before_read_503(ctx, monkeypatch):
    """A pool deleted between the insert's collision and the read of the row it
    collided with: the slot is free again, so 503 with Retry-After, not a 500."""

    async def raced(*_args, **_kwargs):
        raise TransientWriteRaceError(
            row_label="sequenced_pool", slot_summary="sequenced_pool_idx=1"
        )

    monkeypatch.setattr(sequencing_run_routes, "insert_sequenced_pool", raced)
    run_idx = await _seed_sequencing_run(ctx, "idx-raced")
    pool_idx = await free_reserved_pool_idx(ctx["pool"])
    resp = await _post_pool(ctx["admin"], ctx, run_idx, sequenced_pool_idx=pool_idx)
    assert resp.status_code == 503, resp.text
    assert resp.headers["retry-after"] == "1"
    assert "resubmit the identical request" in resp.json()["detail"]


async def test_create_sequenced_pool_without_idx_mints_above_reserved_band(ctx):
    """A minted pool idx is at or above LEGACY_IDX_RESERVED_CEILING."""
    run_idx = await _seed_sequencing_run(ctx, "idx-minted")
    resp = await _post_pool(ctx["wet"], ctx, run_idx)
    assert resp.status_code == 201, resp.text
    assert resp.json()["sequenced_pool_idx"] >= LEGACY_IDX_RESERVED_CEILING

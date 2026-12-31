"""A reference's `sortmerna` index: registering it, and binding its current one for a
step that loads it."""

from __future__ import annotations

import json
import uuid

import pytest
from qiita_common.amplicon_constants import SORTMERNA_REFERENCE_IDX_BINDING
from qiita_common.backend_failure import BackendFailure, FailureKind
from qiita_common.models import (
    INDEX_BUILD_TICKET_PARAM,
    INDEX_TYPE_SORTMERNA,
    SHA256SUMS_SHA256_PARAM,
    ReferenceStatus,
)
from qiita_common.sortmerna_constants import (
    SORTMERNA_INDEX_PATH_BINDING,
    SORTMERNA_INDEX_SUMS_SHA256_BINDING,
    SORTMERNA_LIBRARY,
    SORTMERNA_REFERENCE_LABEL_BINDING,
    SORTMERNA_SEED_WIN_LEN,
    SORTMERNA_SEED_WIN_LEN_PARAM,
    SORTMERNA_VERSION_PARAM,
)
from qiita_common.testing.library_version import library_version_stub

from qiita_control_plane.actions.library import register_index
from qiita_control_plane.runner._reference import (
    _require_sortmerna_reference,
    _resolve_sortmerna_index,
)

pytestmark = pytest.mark.db

# The SortMeRNA the staged miint links, stood in for so these run without miint.
_LINKED = "4.3.7"


@pytest.fixture(autouse=True)
def _linked_sortmerna(monkeypatch):
    monkeypatch.setattr(
        "qiita_control_plane.runner._reference.staged_library_version",
        library_version_stub(SORTMERNA_LIBRARY, _LINKED),
    )


@pytest.fixture
async def reference(postgres_pool, human_admin_session):
    ref = await postgres_pool.fetchval(
        "INSERT INTO qiita.reference (name, version, kind, status, created_by_idx)"
        " VALUES ($1, '1.0', 'sequence_reference', $2, $3) RETURNING reference_idx",
        f"sortmerna-test-{uuid.uuid4()}",
        ReferenceStatus.ACTIVE,
        human_admin_session["principal_idx"],
    )
    try:
        yield ref
    finally:
        await postgres_pool.execute(
            "DELETE FROM qiita.reference_index WHERE reference_idx = $1", ref
        )
        await postgres_pool.execute("DELETE FROM qiita.reference WHERE reference_idx = $1", ref)


def _params(
    build_ticket: int, seed_win_len: int = SORTMERNA_SEED_WIN_LEN, version: str = _LINKED
) -> dict:
    return {
        SORTMERNA_SEED_WIN_LEN_PARAM: seed_win_len,
        SORTMERNA_VERSION_PARAM: version,
        SHA256SUMS_SHA256_PARAM: f"{build_ticket:064x}",
        INDEX_BUILD_TICKET_PARAM: build_ticket,
    }


def _relpath(reference_idx: int, build_ticket: int) -> str:
    return f"references/{reference_idx}/sortmerna/{build_ticket}"


async def _resolve(pool, reference_idx):
    return await _resolve_sortmerna_index(pool, {SORTMERNA_REFERENCE_IDX_BINDING: reference_idx})


async def _label(pool, reference_idx) -> str:
    name, version = await pool.fetchrow(
        "SELECT name, version FROM qiita.reference WHERE reference_idx = $1", reference_idx
    )
    return f"{name} {version}"


async def _register(pool, reference_idx, build_ticket, params=None):
    await register_index(
        pool,
        reference_idx,
        INDEX_TYPE_SORTMERNA,
        _relpath(reference_idx, build_ticket),
        params if params is not None else _params(build_ticket),
    )


async def test_register_index_records_a_sortmerna_row_once(postgres_pool, reference):
    """The index_type CHECK admits `sortmerna`; a retry registers the same row, and a
    folder sealed again with other content is refused."""
    relpath = _relpath(reference, 5)
    first = await register_index(
        postgres_pool, reference, INDEX_TYPE_SORTMERNA, relpath, _params(5)
    )
    again = await register_index(
        postgres_pool, reference, INDEX_TYPE_SORTMERNA, relpath, _params(5)
    )
    assert first == again
    with pytest.raises(ValueError, match="different params"):
        await register_index(
            postgres_pool,
            reference,
            INDEX_TYPE_SORTMERNA,
            relpath,
            {**_params(5), SHA256SUMS_SHA256_PARAM: "f" * 64},
        )


async def test_the_newest_build_tickets_index_is_bound(postgres_pool, reference):
    for ticket in (9, 5):
        await _register(postgres_pool, reference, ticket)
    assert await _resolve(postgres_pool, reference) == {
        SORTMERNA_INDEX_PATH_BINDING: _relpath(reference, 9),
        SORTMERNA_INDEX_SUMS_SHA256_BINDING: f"{9:064x}",
        SORTMERNA_REFERENCE_LABEL_BINDING: await _label(postgres_pool, reference),
    }


async def _refusal(pool, reference) -> BackendFailure:
    with pytest.raises(BackendFailure) as ei:
        await _resolve(pool, reference)
    assert ei.value.kind == FailureKind.BAD_INPUT
    return ei.value


async def test_a_reference_without_an_index_is_refused(postgres_pool, reference):
    failure = await _refusal(postgres_pool, reference)
    assert f"reference {await _label(postgres_pool, reference)} has no SortMeRNA index" in (
        failure.reason
    )
    assert "ask a system_admin to run build-sortmerna-index" in failure.reason


async def test_a_current_index_at_another_seed_length_is_refused(postgres_pool, reference):
    await _register(postgres_pool, reference, 5)
    await _register(postgres_pool, reference, 12, _params(12, seed_win_len=20))
    failure = await _refusal(postgres_pool, reference)
    assert "seed length 20" in failure.reason


async def test_a_current_index_another_sortmerna_built_is_refused(postgres_pool, reference):
    """The staged miint's SortMeRNA is checked at submit, so a ticket on a stale index
    fails before any step; the refusal names the reference, not the folder."""
    await _register(postgres_pool, reference, 5)
    await _register(postgres_pool, reference, 12, _params(12, version="4.3.6"))
    failure = await _refusal(postgres_pool, reference)
    assert f"reference {await _label(postgres_pool, reference)}" in failure.reason
    assert f"built by SortMeRNA 4.3.6 at seed length {SORTMERNA_SEED_WIN_LEN}" in (failure.reason)
    assert f"runs SortMeRNA {_LINKED}" in failure.reason
    assert "Ask a system_admin to run build-sortmerna-index" in failure.reason
    assert _relpath(reference, 12) not in failure.reason


async def test_a_current_index_the_staged_sortmerna_built_is_bound(postgres_pool, reference):
    await _register(postgres_pool, reference, 5, _params(5, version="4.3.6"))
    await _register(postgres_pool, reference, 12)
    bound = await _resolve(postgres_pool, reference)
    assert bound[SORTMERNA_INDEX_PATH_BINDING] == _relpath(reference, 12)


@pytest.mark.parametrize(
    ("key", "what"),
    [
        (INDEX_BUILD_TICKET_PARAM, "the work ticket that built it"),
        (SHA256SUMS_SHA256_PARAM, "its folder's SHA256SUMS hash"),
        (SORTMERNA_SEED_WIN_LEN_PARAM, "its seed length"),
        (SORTMERNA_VERSION_PARAM, "the SortMeRNA that built it"),
    ],
)
async def test_a_row_missing_a_param_is_refused_not_ranked(postgres_pool, reference, key, what):
    """The current row is refused, not passed over, when it lacks a param, and the
    refusal says in words what it lacks; one that records no build ticket sorts first."""
    await _register(postgres_pool, reference, 5)
    await postgres_pool.execute(
        "INSERT INTO qiita.reference_index (reference_idx, index_type, fs_path, params)"
        " VALUES ($1, $2, $3, $4::jsonb)",
        reference,
        INDEX_TYPE_SORTMERNA,
        _relpath(reference, 99),
        json.dumps({k: v for k, v in _params(99).items() if k != key}),
    )
    with pytest.raises(RuntimeError) as ei:
        await _resolve(postgres_pool, reference)
    assert str(ei.value).endswith(f"does not record {what}")
    assert key not in str(ei.value)


async def test_a_build_refuses_a_reference_the_denoise_step_could_not_read(
    postgres_pool, reference
):
    await postgres_pool.execute(
        "UPDATE qiita.reference SET kind = 'artifact_sequence_set' WHERE reference_idx = $1",
        reference,
    )
    with pytest.raises(BackendFailure, match="not a sequence_reference") as ei:
        await _require_sortmerna_reference(postgres_pool, reference)
    assert ei.value.kind == FailureKind.BAD_INPUT
